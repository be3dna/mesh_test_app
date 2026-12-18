#!/usr/bin/env bash
# Install the MeshBenchmark RNS echo server on Debian / Raspberry Pi OS.
# Run from an ordinary user account; sudo is used only for system changes.
# Usage: ./install.sh [node-id] [config-path]
set -Eeuo pipefail

# Keep an interactive terminal open long enough to show why installation
# failed. This is especially useful when the script is launched from a file
# manager, where the terminal would otherwise disappear immediately.
pause_after_error() {
    local status=$?
    if [[ -t 0 ]]; then
        if (( status != 0 )); then
            printf '\nInstallation failed (exit code %d). Press Enter to close this terminal.\n' "$status" >&2
        else
            printf '\nFinished. Press Enter to close this terminal.\n'
        fi
        read -r || true
    fi
    return "$status"
}
trap pause_after_error EXIT

SERVICE=meshbenchmark-server
NODE_ID="${1:-node-01}"
PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
CONFIG="${2:-config.toml}"
VENV="$PROJECT_DIR/.venv"

die() { printf 'Error: %s\n' "$*" >&2; exit 1; }

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    printf 'Usage: %s [node-id] [config-path]\n' "$0"
    printf 'Defaults: node-01, config.toml (relative to repository root)\n'
    printf 'MESHBENCHMARK_LED=auto|off|LED_NAME (default: auto)\n'
    printf 'MESHBENCHMARK_LED_INVERT=0|1 (default: 0)\n'
    exit 0
fi

[[ $# -le 2 ]] || die "Use: $0 [node-id] [config-path]"
[[ $EUID -ne 0 ]] || die "Run as an ordinary user, without sudo."
command -v sudo >/dev/null || die "sudo is required."
command -v apt-get >/dev/null || die "Debian or Raspberry Pi OS is required."
command -v systemctl >/dev/null || die "systemd is required."
[[ -d /run/systemd/system ]] || die "systemd is not running."
[[ -f "$PROJECT_DIR/main.py" ]] || die "Place install.sh next to main.py."
[[ -f "$PROJECT_DIR/requirements.txt" || -f "$PROJECT_DIR/pyproject.toml" ]] ||
    die "Repository must contain requirements.txt or pyproject.toml."

RUN_USER="$(id -un)"
RUN_HOME="$(getent passwd "$RUN_USER" | cut -d: -f6)"
[[ -n "$RUN_HOME" && -d "$RUN_HOME" ]] || die "Cannot resolve user home."
if [[ "$CONFIG" != /* ]]; then CONFIG="$PROJECT_DIR/$CONFIG"; fi
[[ -r "$CONFIG" && -f "$CONFIG" ]] ||
    die "Config not found: $CONFIG. Create or configure it before installation."
CONFIG="$(realpath -- "$CONFIG")"

# RNS uses a separate ConfigObj file, not the application's TOML file.
RNS_CONFIG="$RUN_HOME/.reticulum/config"

# Restrict characters inserted in systemd directives to prevent expansion and
# ambiguous escaping. Ordinary Linux paths and node names are supported.
for value in "$PROJECT_DIR" "$CONFIG" "$RUN_HOME"; do
    [[ "$value" =~ ^/[a-zA-Z0-9_./@+-]+$ ]] ||
        die "Use paths without spaces or special characters: $value"
done
[[ "$RUN_USER" =~ ^[a-zA-Z0-9_.-]+$ ]] || die "Unsupported username."
[[ "$NODE_ID" =~ ^[a-zA-Z0-9_.-]+$ ]] || die "Unsupported node ID."

printf 'Installing %s for %s in %s\n' "$SERVICE" "$RUN_USER" "$PROJECT_DIR"
sudo -v
sudo apt-get update
sudo apt-get install -y gcc python3 python3-dev python3-venv

# Do not change the active Python environment of the operating system.
python3 -m venv "$VENV"
if [[ -f "$PROJECT_DIR/requirements.txt" ]]; then
    env -u CC -u CXX "$VENV/bin/python" -m pip install -r "$PROJECT_DIR/requirements.txt"
else
    # psutil may need a native build on ARMv6. Do not accidentally reuse a
    # cross-compiler setting such as CC=arm-linux-gnueabihf-gcc.
    env -u CC -u CXX "$VENV/bin/python" -m pip install "$PROJECT_DIR"
fi

# Create the default RNS config automatically. Radio parameters are deliberately
# not guessed: add an RNode/TCP interface to this file for the target hardware.
if [[ ! -f "$RNS_CONFIG" ]]; then
    install -d -m 0700 "$RUN_HOME/.reticulum"
    cat > "$RNS_CONFIG" <<'RNSCONFIG'
[reticulum]
  share_instance = Yes
  enable_transport = No
RNSCONFIG
    chmod 0600 "$RNS_CONFIG"
    printf 'Created default Reticulum config: %s\n' "$RNS_CONFIG"
    printf 'Add your RNode or TCP interface there before starting measurements.\n'
fi

# The Debian dialout group grants access to serial RNode devices (USB/UART)
# only to this service, without adding the login user to the group.
SERIAL_GROUP=""
if getent group dialout >/dev/null; then
    SERIAL_GROUP="SupplementaryGroups=dialout"
fi

UNIT="$(mktemp)"
trap 'rm -f -- "$UNIT"' EXIT

cat > "$UNIT" <<UNITFILE
[Unit]
Description=MeshBenchmark RNS echo server
After=network.target
StartLimitIntervalSec=0

[Service]
Type=exec
User=$RUN_USER
$SERIAL_GROUP
WorkingDirectory=$PROJECT_DIR
Environment=HOME=$RUN_HOME
Environment=PYTHONUNBUFFERED=1
ExecStart=$VENV/bin/python $PROJECT_DIR/main.py server --config $CONFIG --node-id $NODE_ID
Restart=on-failure
RestartSec=10s
KillSignal=SIGINT
TimeoutStopSec=30s

[Install]
WantedBy=multi-user.target
UNITFILE

sudo install -m 0644 "$UNIT" "/etc/systemd/system/$SERVICE.service"
sudo systemctl daemon-reload
sudo systemctl enable "$SERVICE.service"

# Optional status LED. This is separate from the server process so that it
# continues indicating failures even if main.py cannot be started.
LED_NAME="${MESHBENCHMARK_LED:-auto}"
LED_INVERT="${MESHBENCHMARK_LED_INVERT:-0}"
[[ "$LED_INVERT" =~ ^[01]$ ]] || die "MESHBENCHMARK_LED_INVERT must be 0 or 1."
if [[ "$LED_NAME" == auto ]]; then
    LED_NAME=off
    if grep -aq 'Raspberry Pi' /proc/device-tree/model 2>/dev/null; then
        for name in ACT act led0; do
            if [[ -f "/sys/class/leds/$name/brightness" && -f "/sys/class/leds/$name/trigger" ]]; then
                LED_NAME="$name"
                break
            fi
        done
    fi
fi

LED_SERVICE=meshbenchmark-led.service
if [[ "$LED_NAME" != off ]]; then
    [[ "$LED_NAME" =~ ^[a-zA-Z0-9_:-]+$ ]] || die "Invalid LED name."
    [[ -f "/sys/class/leds/$LED_NAME/brightness" && -f "/sys/class/leds/$LED_NAME/trigger" ]] ||
        die "LED not available: $LED_NAME"
    LED_HELPER="$(mktemp)"
    LED_UNIT="$(mktemp)"
    trap 'rm -f -- "$UNIT" "$LED_HELPER" "$LED_UNIT"' EXIT

    cat > "$LED_HELPER" <<'PYTHON'
#!/usr/bin/env python3
"""Independent systemd service indicator using the Linux LED class."""
import math
import pathlib
import re
import signal
import subprocess
import sys
import threading
import time

SERVICE = "meshbenchmark-server.service"
PERIOD = 0.01  # 100 Hz software PWM
BREATH_SECONDS = 3.0
stop = threading.Event()
mode = "starting"


def get_mode():
    try:
        result = subprocess.run(
            ["systemctl", "show", SERVICE, "-p", "ActiveState",
             "-p", "SubState", "-p", "Result", "-p", "MainPID"],
            capture_output=True, text=True, timeout=2, check=True,
        )
        fields = dict(line.split("=", 1) for line in result.stdout.splitlines()
                      if "=" in line)
    except (OSError, subprocess.SubprocessError):
        return "error"
    active = fields.get("ActiveState")
    sub = fields.get("SubState")
    if active == "failed" or sub == "auto-restart":
        return "error"
    if active == "active" and sub == "running" and fields.get("MainPID", "0") != "0":
        return "running"
    if fields.get("Result", "success") != "success":
        return "error"
    if active in ("activating", "reloading"):
        return "starting"
    return "off"


def monitor():
    global mode
    while not stop.is_set():
        mode = get_mode()
        stop.wait(0.4)


def signal_stop(*_):
    stop.set()


def main():
    led = pathlib.Path("/sys/class/leds") / sys.argv[1]
    invert = sys.argv[2] == "1"
    trigger = led / "trigger"
    brightness = led / "brightness"
    maximum = int((led / "max_brightness").read_text().strip())
    if maximum < 1:
        raise RuntimeError("Invalid LED max_brightness")
    match = re.search(r"\[([^]]+)\]", trigger.read_text())
    original_trigger = match.group(1) if match else "none"
    original_brightness = brightness.read_text().strip()
    last = None

    def write_led(on):
        nonlocal last
        value = maximum if bool(on) != invert else 0
        if value != last:
            brightness.write_text(str(value) + "\n")
            last = value

    signal.signal(signal.SIGTERM, signal_stop)
    signal.signal(signal.SIGINT, signal_stop)
    trigger.write_text("none\n")
    try:
        worker = threading.Thread(target=monitor, daemon=True)
        worker.start()
        last_mode = None
        started = time.monotonic()
        while not stop.is_set():
            now = time.monotonic()
            current = mode
            if current != last_mode:
                started = now
                last_mode = current
            elapsed = now - started
            if current == "running":
                # ACT often has only on/off brightness, so use duty-cycle PWM.
                duty = (1 - math.cos(2 * math.pi * elapsed / BREATH_SECONDS)) / 2
                if duty < 0.025:
                    write_led(False)
                    stop.wait(PERIOD)
                elif duty > 0.975:
                    write_led(True)
                    stop.wait(PERIOD)
                else:
                    write_led(True)
                    stop.wait(PERIOD * duty)
                    write_led(False)
                    stop.wait(max(0.0, PERIOD - (time.monotonic() - now)))
            elif current == "error":
                # Four flashes per second.
                write_led(int(elapsed / 0.125) % 2 == 0)
                stop.wait(0.025)
            else:
                write_led(current == "starting")
                stop.wait(0.05)
    finally:
        # Re-enable the original ACT activity trigger when stopping normally.
        if original_trigger == "none":
            brightness.write_text(original_brightness + "\n")
        else:
            trigger.write_text(original_trigger + "\n")


if __name__ == "__main__":
    main()
PYTHON

    cat > "$LED_UNIT" <<LEDUNIT
[Unit]
Description=MeshBenchmark ACT LED status indicator
After=local-fs.target
StartLimitIntervalSec=0

[Service]
Type=exec
ExecStart=/usr/bin/python3 /usr/local/libexec/meshbenchmark/status-led.py $LED_NAME $LED_INVERT
Restart=on-failure
RestartSec=5s
NoNewPrivileges=true
ProtectHome=true
TimeoutStopSec=5s

[Install]
WantedBy=multi-user.target
LEDUNIT

    # Install a root-owned copy; never run a repository-writable Python
    # helper as root from a systemd service.
    sudo install -d -m 0755 /usr/local/libexec/meshbenchmark
    sudo install -o root -g root -m 0644 "$LED_HELPER" /usr/local/libexec/meshbenchmark/status-led.py
    sudo install -o root -g root -m 0644 "$LED_UNIT" "/etc/systemd/system/$LED_SERVICE"
    sudo systemctl daemon-reload
    sudo systemctl enable "$LED_SERVICE"
    sudo systemctl restart "$LED_SERVICE"
    printf 'Status LED enabled: %s\n' "$LED_NAME"
elif [[ -f "/etc/systemd/system/$LED_SERVICE" ]]; then
    sudo systemctl disable --now "$LED_SERVICE"
    printf 'Status LED disabled.\n'
else
    printf 'Status LED skipped (no supported ACT LED detected or disabled).\n'
fi

sudo systemctl restart "$SERVICE.service"

printf '\nInstallation complete. Service enabled for boot.\n'
printf 'Check status: systemctl status %s\n' "$SERVICE"
printf 'Follow logs:  sudo journalctl -u %s -f\n' "$SERVICE"
printf 'Stop service: sudo systemctl stop %s\n' "$SERVICE"
