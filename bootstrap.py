"""Obtém versões imutáveis dos componentes próprios, sem copiar código manualmente."""
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent


def main():
    pins = json.loads((ROOT / "dependencies.json").read_text())
    for name, sha in pins.items():
        target = ROOT / ".deps" / name
        if not target.exists():
            target.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git","clone","--no-checkout",f"https://github.com/KetlenGeo/{name}.git",str(target)],check=True)
        subprocess.run(["git","-C",str(target),"fetch","origin",sha],check=True)
        subprocess.run(["git","-C",str(target),"checkout","--detach",sha],check=True)
        actual = subprocess.check_output(["git","-C",str(target),"rev-parse","HEAD"],text=True).strip()
        if actual != sha:
            raise RuntimeError(f"Versão incorreta: {name}")


if __name__ == "__main__":
    main()
