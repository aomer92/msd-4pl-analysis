"""Tests for the Windows in-app updater (single-file and onedir update zips).

Runs anywhere for layout detection and swap-script content.  On Windows it
also executes the generated .bat for real against temp folders.

    python tests/test_windows_updater.py
"""
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import msd_4pl_analysis as msd  # noqa: E402

EXE = "MSD 4PL Analysis.exe"


def write(path, text=""):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


def read(path):
    with open(path) as f:
        return f.read()


def make_onefile_stage(root, text="NEW"):
    write(os.path.join(root, EXE), text)
    return root


def make_onedir_stage(root, top=None, text="NEW"):
    base = os.path.join(root, top) if top else root
    write(os.path.join(base, EXE), text)
    write(os.path.join(base, "_internal", "new.dll"), "new dll")
    return root


def test_layout_detection():
    with tempfile.TemporaryDirectory() as t:
        stage = make_onefile_stage(os.path.join(t, "a"))
        exe, onedir = msd._find_update_exe(stage)
        assert os.path.basename(exe) == EXE and onedir is False

    with tempfile.TemporaryDirectory() as t:
        stage = make_onedir_stage(os.path.join(t, "b"))
        exe, onedir = msd._find_update_exe(stage)
        assert os.path.basename(exe) == EXE and onedir is True

    # zip made from a folder: everything sits under one top-level directory
    with tempfile.TemporaryDirectory() as t:
        stage = make_onedir_stage(os.path.join(t, "c"), top="MSD 4PL Analysis")
        exe, onedir = msd._find_update_exe(stage)
        assert os.path.basename(exe) == EXE and onedir is True

    # a helper exe inside _internal must not be picked over the app exe
    with tempfile.TemporaryDirectory() as t:
        stage = make_onedir_stage(os.path.join(t, "d"))
        write(os.path.join(stage, "_internal", "helper.exe"), "x")
        write(os.path.join(stage, "aaa.exe"), "x")
        exe, onedir = msd._find_update_exe(stage)
        assert os.path.basename(exe) == EXE and onedir is True

    # no exe at all -> clear error
    with tempfile.TemporaryDirectory() as t:
        write(os.path.join(t, "readme.txt"), "x")
        try:
            msd._find_update_exe(t)
        except FileNotFoundError:
            pass
        else:
            raise AssertionError("expected FileNotFoundError")


def test_bat_content():
    cur = r"C:\Apps\MSD\MSD 4PL Analysis.exe"
    single = msd._build_windows_update_bat(r"C:\stage\new.exe", False, cur, r"C:\stage")
    assert 'copy /Y "C:\\stage\\new.exe"' in single and "robocopy" not in single
    assert single.rstrip().endswith('del "%~f0"')

    one = msd._build_windows_update_bat(r"C:\stage\MSD 4PL Analysis.exe", True, cur, r"C:\stage")
    assert "robocopy" in one and "/MIR" not in one and "/PURGE" not in one
    assert '_internal.old' in one            # rollback path exists
    assert one.index("robocopy") < one.index("rmdir /S /Q \"C:\\Apps\\MSD\\_internal.old\"", one.index("robocopy"))
    # nothing in the update may delete the install folder itself
    assert 'rmdir /S /Q "C:\\Apps\\MSD"' not in one
    print("layout detection + bat content: ok")


def run_bat(bat_text):
    bat = os.path.join(tempfile.gettempdir(), "_msd_updater_test.bat")
    with open(bat, "w") as f:
        f.write(bat_text.replace('del "%~f0"', ""))   # keep the file for debugging
    r = subprocess.run(["cmd.exe", "/c", bat], capture_output=True, text=True)
    os.remove(bat)
    return r


def test_real_swap_windows():
    # --- onedir update over an old onedir install, with a user file beside it
    with tempfile.TemporaryDirectory() as t:
        inst = os.path.join(t, "install")
        write(os.path.join(inst, EXE), "OLD")
        write(os.path.join(inst, "_internal", "old.dll"), "old dll")
        write(os.path.join(inst, "_internal", "stale.dll"), "stale")
        write(os.path.join(inst, "my_notes.txt"), "keep me")
        stage = make_onedir_stage(os.path.join(t, "stage"), top="MSD 4PL Analysis")
        new_exe, onedir = msd._find_update_exe(stage)
        assert onedir
        bat = msd._build_windows_update_bat(new_exe, True, os.path.join(inst, EXE),
                                            stage, wait_seconds=0, relaunch=False)
        r = run_bat(bat)
        assert read(os.path.join(inst, EXE)) == "NEW", r.stdout + r.stderr
        assert os.path.exists(os.path.join(inst, "_internal", "new.dll"))
        assert not os.path.exists(os.path.join(inst, "_internal", "stale.dll"))
        assert not os.path.exists(os.path.join(inst, "_internal.old"))
        assert read(os.path.join(inst, "my_notes.txt")) == "keep me"
        assert not os.path.exists(stage)

    # --- onedir update over an old *single-file* install (the migration case)
    with tempfile.TemporaryDirectory() as t:
        inst = os.path.join(t, "install")
        write(os.path.join(inst, EXE), "OLD ONEFILE")
        write(os.path.join(inst, "my_notes.txt"), "keep me")
        stage = make_onedir_stage(os.path.join(t, "stage"))
        new_exe, onedir = msd._find_update_exe(stage)
        bat = msd._build_windows_update_bat(new_exe, onedir, os.path.join(inst, EXE),
                                            stage, wait_seconds=0, relaunch=False)
        r = run_bat(bat)
        assert read(os.path.join(inst, EXE)) == "NEW", r.stdout + r.stderr
        assert os.path.exists(os.path.join(inst, "_internal", "new.dll"))
        assert read(os.path.join(inst, "my_notes.txt")) == "keep me"

    # --- single-file update over a single-file install (unchanged behaviour)
    with tempfile.TemporaryDirectory() as t:
        inst = os.path.join(t, "install")
        write(os.path.join(inst, EXE), "OLD")
        stage = make_onefile_stage(os.path.join(t, "stage"))
        new_exe, onedir = msd._find_update_exe(stage)
        assert not onedir
        bat = msd._build_windows_update_bat(new_exe, onedir, os.path.join(inst, EXE),
                                            stage, wait_seconds=0, relaunch=False)
        r = run_bat(bat)
        assert read(os.path.join(inst, EXE)) == "NEW", r.stdout + r.stderr
    print("real .bat swaps (onedir->onedir, onefile->onedir, onefile->onefile): ok")


if __name__ == "__main__":
    test_layout_detection()
    test_bat_content()
    if sys.platform == "win32":
        test_real_swap_windows()
    else:
        print("(skipping real .bat execution: not Windows)")
    print("ALL OK")
