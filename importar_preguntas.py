"""
Importador de preguntas desde un archivo .docx a preguntas.json.

Formato esperado en el .docx:

1. ¿Cuál es un ejemplo de computación en la nube?
A. Una interacción continua...
B. Una infraestructura...
C. Un estilo arquitectónico...
D. Un servicio que ofrece acceso...
Respuesta: D
Justificación: La computación en la nube permite...

Para selección múltiple:
Respuesta: A, C

Uso:
    python importar_preguntas.py preguntas.docx
"""
import argparse
import json
import re
from pathlib import Path
from docx import Document

RE_PREGUNTA = re.compile(r"^\s*(\d+)[\.\)]\s*(.+)$")
RE_OPCION = re.compile(r"^\s*([A-Z])[\.\)]\s*(.+)$")
RE_RESPUESTA = re.compile(r"^\s*(?:Respuesta|R)\s*[:：]\s*(.+)$", re.IGNORECASE)
RE_JUSTIF = re.compile(r"^\s*Justificaci[oó]n\s*[:：]\s*(.+)$", re.IGNORECASE)


def parsear_docx(path: Path) -> list[dict]:
    doc = Document(str(path))
    preguntas: list[dict] = []
    actual: dict | None = None
    modo = None

    for p in doc.paragraphs:
        texto = p.text.strip()
        if not texto:
            continue

        m = RE_PREGUNTA.match(texto)
        if m:
            if actual:
                preguntas.append(actual)
            actual = {
                "id": int(m.group(1)),
                "pregunta": m.group(2).strip(),
                "imagen": None,
                "tipo": "unica",
                "opciones": [],
                "justificacion": "",
            }
            modo = "pregunta"
            continue

        if actual is None:
            continue

        m = RE_OPCION.match(texto)
        if m:
            actual["opciones"].append({
                "clave": m.group(1).upper(),
                "texto": m.group(2).strip(),
                "correcta": False,
            })
            modo = "opcion"
            continue

        m = RE_RESPUESTA.match(texto)
        if m:
            claves = [c.strip().upper() for c in re.split(r"[,\s]+", m.group(1)) if c.strip()]
            if len(claves) > 1:
                actual["tipo"] = "multiple"
            for op in actual["opciones"]:
                if op["clave"] in claves:
                    op["correcta"] = True
            modo = None
            continue

        m = RE_JUSTIF.match(texto)
        if m:
            actual["justificacion"] = m.group(1).strip()
            modo = "justificacion"
            continue

        if modo == "justificacion":
            actual["justificacion"] += " " + texto

    if actual:
        preguntas.append(actual)

    for q in preguntas:
        if not q["opciones"]:
            print(f"⚠️  Pregunta {q['id']} sin opciones, se omite")
        if not any(o["correcta"] for o in q["opciones"]):
            print(f"⚠️  Pregunta {q['id']} sin respuesta marcada como correcta")

    return preguntas


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("docx", type=Path)
    ap.add_argument("--salida", type=Path, default=Path("preguntas.json"))
    args = ap.parse_args()

    if not args.docx.exists():
        print(f"❌ No existe: {args.docx}")
        return

    preguntas = parsear_docx(args.docx)
    with open(args.salida, "w", encoding="utf-8") as f:
        json.dump(preguntas, f, ensure_ascii=False, indent=2)

    print(f"✅ {len(preguntas)} preguntas exportadas a {args.salida}")


if __name__ == "__main__":
    main()