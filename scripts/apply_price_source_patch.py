"""Install a sealed source patch after checking every existing file first."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile


def checked_path(root, name):
    path=(root/name).resolve()
    if not path.is_relative_to(root.resolve()) or Path(name).is_absolute() or ".." in Path(name).parts:
        raise ValueError("Ruta fuera del directorio autorizado: "+name)
    return path


def apply_patch(project_dir, bundle_dir, *, apply=False):
    project_dir,bundle_dir=Path(project_dir).resolve(),Path(bundle_dir).resolve()
    manifest=json.loads((bundle_dir/"patch_manifest.json").read_text(encoding="utf-8"))
    if manifest.get("contract")!="sgm-price-current-snapshot-v1":
        raise ValueError("Contrato de parche desconocido")
    for name,expected in manifest["required_files"].items():
        path=checked_path(project_dir,name)
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest()!=expected:
            raise RuntimeError("El componente de base no coincide: "+name)
    updates=[]
    for name,expected in manifest["files"].items():
        source=checked_path(bundle_dir/"payload",name)
        data=source.read_bytes()
        if hashlib.sha256(data).hexdigest()!=expected:
            raise RuntimeError("Contenido del parche alterado: "+name)
        target=checked_path(project_dir,name)
        old=hashlib.sha256(target.read_bytes()).hexdigest() if target.is_file() else None
        if old not in (expected,manifest["base_files"].get(name)):
            raise RuntimeError("Hay cambios locales que este parche no reemplaza: "+name)
        if old is None and name in manifest["base_files"]:
            raise RuntimeError("Falta el archivo de base: "+name)
        updates.append((name,target,data))
    result={"status":"planned","source_commit":manifest["source_commit"],"files":[name for name,_,_ in updates]}
    receipt=checked_path(project_dir,"ops-precios/price-source-patch.json")
    if not apply:return result
    for name,target,data in updates:
        target.parent.mkdir(parents=True,exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent,prefix=".price_patch_",suffix=".pending",delete=False) as stream:
            stream.write(data);temporary=Path(stream.name)
        try:os.replace(temporary,target)
        finally:temporary.unlink(missing_ok=True)
    result["status"]="installed"
    receipt.parent.mkdir(parents=True,exist_ok=True)
    receipt.write_text(json.dumps({**result,"hashes":manifest["files"]},indent=2)+"\n",encoding="utf-8")
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-dir",type=Path,required=True)
    parser.add_argument("--bundle-dir",type=Path,default=Path(__file__).resolve().parent)
    parser.add_argument("--apply",action="store_true")
    args=parser.parse_args()
    print(json.dumps(apply_patch(args.project_dir,args.bundle_dir,apply=args.apply)))


if __name__=="__main__":main()
