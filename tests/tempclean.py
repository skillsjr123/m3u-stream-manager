"""
Delete temp folders when the script or test ends, even when it fails.

Leftover folders (headless Chrome profiles, test data) piled up to about a
million files in AppData\\Local\\Temp and made every Windows sign-in wait
minutes while the profile service walked them (Dec 17, 2026).
"""
import atexit, os, shutil, subprocess, sys, time


def _stop_chrome_using(path):
    # Chrome's child processes outlive a killed parent and keep the profile
    # open. Stop only the chrome.exe processes started with this folder.
    if sys.platform != 'win32':
        return
    ps = ("Get-CimInstance Win32_Process -Filter \"Name='chrome.exe'\" | "
          "Where-Object { $_.CommandLine -and $_.CommandLine.Contains($env:TEMPCLEAN_DIR) } | "
          "ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }")
    try:
        subprocess.run(['powershell', '-NoProfile', '-Command', ps], timeout=30,
                       env={**os.environ, 'TEMPCLEAN_DIR': path},
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception:
        pass


def _remove(path):
    for attempt in range(20):
        shutil.rmtree(path, ignore_errors=True)
        if not os.path.exists(path):
            return
        if attempt == 0:
            _stop_chrome_using(path)
        time.sleep(0.5)  # a closing process can hold files for a moment


def remove_at_exit(path):
    """Register path for deletion at exit and hand it back unchanged."""
    atexit.register(_remove, os.fspath(path))
    return path
