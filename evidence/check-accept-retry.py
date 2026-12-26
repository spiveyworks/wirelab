"""Check that `Checks.dll accept-retry` rejects a C# listener that depends on the host's clock to retry."""
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SERVER, IDLE = "src/csharp/Server.cs", "src/csharp/IdleSlots.cs"
CHANGES = {
    "let a refused timer end the slot": (SERVER, "                    catch (Exception)\n                    {\n                        // The host's clock",
        "                    catch (Exception) when (accepting.IsCancellationRequested)\n                    {\n                        // The host's clock", "accept", "ended some of them"),
    "retry at once": ("src/csharp/TimerlessPause.cs", "Thread.Sleep((int)Math.Clamp(wanted.TotalMilliseconds, 1, 10))", "Thread.Sleep((int)Math.Clamp(wanted.TotalMilliseconds, 0, 0))",
        "accept", "The slots are spinning"),
    "let a refused timer end the watch over idle connections": (IDLE, "catch (Exception) when (!accepting.IsCancellationRequested)",
        "catch (System.IO.IOException) when (!accepting.IsCancellationRequested)", "idle", "ended the watch over idle connections"),
}

with tempfile.TemporaryDirectory() as tmp:
    work = Path(tmp)
    shutil.copy(ROOT / "global.json", work)
    for name in ("src/csharp", "tests/library/csharp"):
        shutil.copytree(ROOT / name, work / name, ignore=shutil.ignore_patterns("bin", "obj"))

    def run(part):
        subprocess.run(["dotnet", "build", "tests/library/csharp", "-c", "Release", "--disable-build-servers", "--verbosity", "quiet"],
                       cwd=work, check=True, timeout=180, stdout=subprocess.DEVNULL)
        return subprocess.run(["dotnet", "tests/library/csharp/bin/Release/net11.0/Checks.dll", "accept-retry", part],
                              cwd=work, text=True, capture_output=True, timeout=120)

    done = run("all")
    assert done.returncode == 0, done.stderr
    print("unchanged:", done.stdout.strip(), flush=True)
    for change, (file, old, new, part, message) in CHANGES.items():
        source = (work / file).read_text()
        assert source.count(old) == 1, f"{change}: the original text moved"
        (work / file).write_text(source.replace(old, new))
        done = run(part)
        first = done.stderr.partition("\n")[0]
        assert done.returncode and message in first, f"{change}: expected {message!r}, got {first!r}"
        print(f"caught: {change}: {first.partition(': ')[2][:150]}", flush=True)
        (work / file).write_text(source)
