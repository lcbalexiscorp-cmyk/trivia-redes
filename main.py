import json
import asyncio
import sqlite3
from datetime import datetime
from pathlib import Path
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).parent
PREGUNTAS_FILE = BASE_DIR / "preguntas.json"
IMAGENES_DIR = BASE_DIR / "imagenes"
DB_FILE = BASE_DIR / "trivia.db"

app = FastAPI(title="Trivia Redes v2")

if IMAGENES_DIR.exists():
    app.mount("/imagenes", StaticFiles(directory=str(IMAGENES_DIR)), name="imagenes")


# ---------- Carga de preguntas ----------
def cargar_preguntas() -> list[dict]:
    if not PREGUNTAS_FILE.exists():
        return []
    with open(PREGUNTAS_FILE, encoding="utf-8") as f:
        return json.load(f)


PREGUNTAS = cargar_preguntas()


# ---------- Base de datos ----------
def init_db():
    con = sqlite3.connect(DB_FILE)
    con.executescript("""
        CREATE TABLE IF NOT EXISTS sesiones (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            inicio TEXT NOT NULL,
            fin TEXT,
            total_preguntas INTEGER
        );
        CREATE TABLE IF NOT EXISTS respuestas (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sesion_id INTEGER,
            alumno TEXT NOT NULL,
            pregunta_id INTEGER NOT NULL,
            opcion TEXT,
            correcta INTEGER NOT NULL,
            puntos INTEGER NOT NULL,
            timestamp TEXT NOT NULL,
            FOREIGN KEY (sesion_id) REFERENCES sesiones(id)
        );
    """)
    con.commit()
    con.close()


init_db()


def guardar_sesion_inicio() -> int:
    con = sqlite3.connect(DB_FILE)
    cur = con.execute(
        "INSERT INTO sesiones (inicio, total_preguntas) VALUES (?, ?)",
        (datetime.now().isoformat(), len(PREGUNTAS)),
    )
    con.commit()
    sid = cur.lastrowid
    con.close()
    return sid


def guardar_respuesta(sesion_id: int, alumno: str, pregunta_id: int, opcion: str, correcta: bool, puntos: int):
    con = sqlite3.connect(DB_FILE)
    con.execute(
        "INSERT INTO respuestas (sesion_id, alumno, pregunta_id, opcion, correcta, puntos, timestamp) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (sesion_id, alumno, pregunta_id, opcion, int(correcta), puntos, datetime.now().isoformat()),
    )
    con.commit()
    con.close()


def cerrar_sesion(sesion_id: int):
    con = sqlite3.connect(DB_FILE)
    con.execute("UPDATE sesiones SET fin = ? WHERE id = ?", (datetime.now().isoformat(), sesion_id))
    con.commit()
    con.close()


# ---------- Utilidades ----------
def claves_correctas(pregunta: dict) -> set[str]:
    return {o["clave"] for o in pregunta["opciones"] if o.get("correcta")}


def pregunta_publica(q: dict) -> dict:
    """Lo que ve el alumno: sin pistas de cuál es correcta ni justificación."""
    return {
        "id": q["id"],
        "pregunta": q["pregunta"],
        "imagen": q.get("imagen"),
        "tipo": q.get("tipo", "unica"),
        "opciones": [{"clave": o["clave"], "texto": o["texto"]} for o in q["opciones"]],
    }


# ---------- Gestor de sala ----------
class GestorSala:
    def __init__(self):
        self.tutores: list[WebSocket] = []
        self.alumnos: dict[WebSocket, str] = {}
        self.indice_actual: int = -1
        self.puntajes: dict[str, int] = {}
        self.respondieron_ronda: set[str] = set()
        self.timer_task: asyncio.Task | None = None
        self.segundos_restantes: int = 0
        self.duracion_ronda: int = 30
        self.sesion_id: int | None = None

    def _estado_tutor_payload(self) -> dict:
        q = PREGUNTAS[self.indice_actual] if 0 <= self.indice_actual < len(PREGUNTAS) else None
        return {
            "tipo": "estado_tutor",
            "indice": self.indice_actual,
            "total": len(PREGUNTAS),
            "pregunta": q,
            "total_alumnos": len(self.alumnos),
            "puntajes": self.puntajes,
            "respondieron": sorted(self.respondieron_ronda),
            "alumnos_conectados": sorted(set(self.alumnos.values())),
            "segundos_restantes": self.segundos_restantes,
        }

    async def _broadcast_tutores(self):
        data = json.dumps(self._estado_tutor_payload())
        for t in list(self.tutores):
            try:
                await t.send_text(data)
            except Exception:
                self.tutores.remove(t)

    async def _broadcast_alumnos(self, payload: dict):
        data = json.dumps(payload)
        for ws in list(self.alumnos.keys()):
            try:
                await ws.send_text(data)
            except Exception:
                self.alumnos.pop(ws, None)

    async def conectar_tutor(self, ws: WebSocket):
        await ws.accept()
        self.tutores.append(ws)
        await ws.send_text(json.dumps(self._estado_tutor_payload()))

    async def conectar_alumno(self, ws: WebSocket, nombre: str):
        nombre = nombre.strip()[:40]
        if not nombre:
            await ws.close(code=1008)
            return
        await ws.accept()
        self.alumnos[ws] = nombre
        self.puntajes.setdefault(nombre, 0)
        await self._broadcast_tutores()
        if 0 <= self.indice_actual < len(PREGUNTAS):
            await self.enviar_pregunta_alumno(ws, ya_respondio=nombre in self.respondieron_ronda)

    def desconectar(self, ws: WebSocket):
        if ws in self.tutores:
            self.tutores.remove(ws)
        if ws in self.alumnos:
            self.alumnos.pop(ws, None)

    async def enviar_pregunta_alumno(self, ws: WebSocket, ya_respondio: bool = False):
        if not (0 <= self.indice_actual < len(PREGUNTAS)):
            return
        q = PREGUNTAS[self.indice_actual]
        payload = {
            "tipo": "nueva_pregunta",
            "numero": self.indice_actual + 1,
            "total": len(PREGUNTAS),
            "segundos": self.segundos_restantes,
            "ya_respondio": ya_respondio,
            **pregunta_publica(q),
        }
        try:
            await ws.send_text(json.dumps(payload))
        except Exception:
            self.alumnos.pop(ws, None)

    async def _timer_ronda(self, duracion: int):
        try:
            for s in range(duracion, 0, -1):
                self.segundos_restantes = s
                await self._broadcast_tutores()
                await asyncio.sleep(1)
            self.segundos_restantes = 0
            await self._cerrar_ronda()
        except asyncio.CancelledError:
            self.segundos_restantes = 0
            raise

    async def _cerrar_ronda(self):
        if not (0 <= self.indice_actual < len(PREGUNTAS)):
            return
        for ws, nombre in list(self.alumnos.items()):
            if nombre not in self.respondieron_ronda:
                await ws.send_text(json.dumps({
                    "tipo": "resultado_propio",
                    "correcta": False,
                    "puntos": self.puntajes.get(nombre, 0),
                    "mensaje": "Tiempo agotado",
                }))
        await self._broadcast_tutores()

    async def siguiente_pregunta(self):
        if self.timer_task and not self.timer_task.done():
            self.timer_task.cancel()
        if self.indice_actual == -1:
            self.sesion_id = guardar_sesion_inicio()
        self.indice_actual += 1
        self.respondieron_ronda.clear()
        if self.indice_actual < len(PREGUNTAS):
            self.segundos_restantes = self.duracion_ronda
            for ws in list(self.alumnos.keys()):
                await self.enviar_pregunta_alumno(ws)
            await self._broadcast_tutores()
            self.timer_task = asyncio.create_task(self._timer_ronda(self.duracion_ronda))
        else:
            await self._broadcast_alumnos({"tipo": "fin_juego", "puntajes": self.puntajes})
            await self._broadcast_tutores()
            if self.sesion_id:
                cerrar_sesion(self.sesion_id)
                self.sesion_id = None

    async def reiniciar(self):
        if self.timer_task and not self.timer_task.done():
            self.timer_task.cancel()
        if self.sesion_id:
            cerrar_sesion(self.sesion_id)
            self.sesion_id = None
        self.indice_actual = -1
        self.respondieron_ronda.clear()
        self.puntajes = {n: 0 for n in self.alumnos.values()}
        self.segundos_restantes = 0
        await self._broadcast_alumnos({"tipo": "reinicio"})
        await self._broadcast_tutores()

    async def procesar_respuesta(self, ws: WebSocket, payload_raw: str):
        nombre = self.alumnos.get(ws)
        if not nombre or nombre in self.respondieron_ronda:
            return
        if not (0 <= self.indice_actual < len(PREGUNTAS)):
            return

        q = PREGUNTAS[self.indice_actual]
        claves_validas = {o["clave"] for o in q["opciones"]}

        try:
            data = json.loads(payload_raw)
            seleccion = set(data.get("opciones", []))
        except Exception:
            seleccion = {payload_raw.strip().upper()}

        seleccion = {s for s in seleccion if s in claves_validas}
        if not seleccion:
            return

        self.respondieron_ronda.add(nombre)
        correctas = claves_correctas(q)
        es_correcta = seleccion == correctas

        puntos_ganados = 100 if es_correcta else 0
        if puntos_ganados:
            self.puntajes[nombre] = self.puntajes.get(nombre, 0) + puntos_ganados

        if self.sesion_id:
            guardar_respuesta(
                self.sesion_id, nombre, q["id"],
                ",".join(sorted(seleccion)), es_correcta, puntos_ganados,
            )

        await ws.send_text(json.dumps({
            "tipo": "resultado_propio",
            "correcta": es_correcta,
            "puntos": self.puntajes[nombre],
            "correctas": sorted(correctas),
        }))
        await self._broadcast_tutores()
        if len(self.respondieron_ronda) >= len(self.alumnos) and self.alumnos:
            if self.timer_task and not self.timer_task.done():
                self.timer_task.cancel()
            self.segundos_restantes = 0
            await self._broadcast_tutores()


gestor = GestorSala()


# ---------- HTML ----------
HTML_BASE = r"""
<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Trivia Redes en Vivo</title>
<style>
  body { font-family: system-ui, sans-serif; max-width: 820px; margin: 20px auto; padding: 15px; background: #f4f6f9; color: #1e293b; }
  .card { background: white; padding: 20px; border-radius: 10px; box-shadow: 0 2px 8px rgba(0,0,0,0.08); margin-bottom: 15px; }
  button { display: block; width: 100%; text-align: left; padding: 12px 15px; margin: 8px 0; border: 2px solid #cbd5e1; border-radius: 8px; background: #fff; font-size: 15px; cursor: pointer; }
  button:hover:not(:disabled) { border-color: #2563eb; background: #eff6ff; }
  button:disabled { opacity: 0.6; cursor: not-allowed; }
  button.sel { border-color: #10b981; background: #ecfdf5; }
  .btn-primary { background: #2563eb; color: white; border: none; text-align: center; font-weight: bold; }
  .btn-danger { background: #dc2626; color: white; border: none; text-align: center; font-weight: bold; }
  .btn-ok { background: #10b981; color: white; border: none; text-align: center; font-weight: bold; }
  .tutor-box { background: #ecfdf5; border-left: 4px solid #10b981; padding: 12px; margin-top: 12px; border-radius: 4px; }
  .timer { font-size: 22px; font-weight: bold; color: #dc2626; text-align: center; margin: 8px 0; }
  .preg-img { max-width: 100%; border-radius: 8px; margin: 10px 0; }
  input { width: 100%; padding: 10px; font-size: 16px; margin-bottom: 10px; box-sizing: border-box; border: 1px solid #cbd5e1; border-radius: 6px; }
  ul { padding-left: 20px; }
  .badge { display: inline-block; background: #e0e7ff; color: #3730a3; font-size: 12px; padding: 2px 8px; border-radius: 10px; margin-left: 6px; }
</style>
</head>
<body>
<div id="app" class="card">Cargando...</div>
<script>
const esTutor = window.location.pathname.includes('/tutor');
const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
const app = document.getElementById('app');
let ws = null;
let ultimoEstadoTutor = {};
let seleccion = new Set();

if (esTutor) {
  ws = new WebSocket(`${proto}//${window.location.host}/ws/tutor`);
  ws.onmessage = (e) => {
    const d = JSON.parse(e.data);
    if (d.tipo === 'estado_tutor' || d.tipo === 'conteo') renderTutor(d);
  };
  ws.onclose = () => { app.innerHTML = '<h3>Desconectado del servidor</h3>'; };
} else {
  app.innerHTML = `
    <h2>Ingresa a la Trivia de Redes</h2>
    <input id="nombre" placeholder="Escribe tu nombre completo..." />
    <button class="btn-primary" onclick="entrarAlumno()">Unirme a la sala</button>
  `;
}

function renderTutor(d) {
  ultimoEstadoTutor = Object.assign({}, ultimoEstadoTutor, d);
  const q = ultimoEstadoTutor.pregunta;
  const tabla = Object.entries(ultimoEstadoTutor.puntajes || {})
    .sort((a, b) => b[1] - a[1])
    .map(([k, v]) => `<li><strong>${k}:</strong> ${v} pts</li>`).join('');
  const respondieron = (ultimoEstadoTutor.respondieron || []).length;
  const total = ultimoEstadoTutor.total_alumnos || 0;

  let cuerpo = '';
  if (q) {
    const img = q.imagen ? `<img class="preg-img" src="/imagenes/${q.imagen}" />` : '';
    const badge = q.tipo === 'multiple' ? '<span class="badge">Selección múltiple</span>' : '';
    const opts = q.opciones.map(o => {
      const ok = o.correcta ? ' ✅' : '';
      return `<li><strong>${o.clave}.</strong> ${o.texto}${ok}</li>`;
    }).join('');
    cuerpo = `
      <div style="margin-top:15px;">
        <h3>Pregunta ${ultimoEstadoTutor.indice + 1} de ${ultimoEstadoTutor.total} ${badge}</h3>
        ${img}
        <p><strong>${q.pregunta}</strong></p>
        <ul>${opts}</ul>
        <div class="tutor-box">
          <strong>💡 ${q.justificacion}</strong>
        </div>
      </div>`;
  } else {
    cuerpo = '<p>Presiona el botón azul cuando tus alumnos estén listos.</p>';
  }

  app.innerHTML = `
    <h2>Panel de Control (Tutor)</h2>
    <p>Alumnos conectados: <strong>${total}</strong> | Respondieron: <strong>${respondieron}/${total}</strong></p>
    <div class="timer">${ultimoEstadoTutor.segundos_restantes ? '⏱ ' + ultimoEstadoTutor.segundos_restantes + 's' : ''}</div>
    <button class="btn-primary" onclick="ws.send('siguiente')">
      ${q ? 'Siguiente Pregunta ➡️' : 'Iniciar Primera Pregunta 🚀'}
    </button>
    <button class="btn-danger" onclick="if(confirm('¿Reiniciar el juego?')) ws.send('reiniciar')">Reiniciar juego 🔄</button>
    ${cuerpo}
    <h3>Marcador en vivo</h3>
    <ul>${tabla || '<li>Sin puntos aún</li>'}</ul>
  `;
}

function entrarAlumno() {
  const nombre = document.getElementById('nombre').value.trim();
  if (!nombre) return alert('Escribe tu nombre');
  ws = new WebSocket(`${proto}//${window.location.host}/ws/alumno/${encodeURIComponent(nombre)}`);
  app.innerHTML = `<h3>¡Hola, ${nombre}!</h3><p>Esperando a que el profesor inicie la pregunta...</p>`;
  ws.onmessage = (e) => {
    const d = JSON.parse(e.data);
    if (d.tipo === 'nueva_pregunta') {
      seleccion = new Set();
      const img = d.imagen ? `<img class="preg-img" src="/imagenes/${d.imagen}" />` : '';
      const badge = d.tipo === 'multiple' ? '<span class="badge">Elige todas las correctas</span>' : '';
      const botones = d.opciones.map(o =>
        `<button data-clave="${o.clave}" onclick="toggle('${o.clave}', this)"><strong>${o.clave}.</strong> ${o.texto}</button>`
      ).join('');
      const extra = d.tipo === 'multiple'
        ? `<button class="btn-ok" onclick="enviarMultiple()">Enviar respuesta ✅</button>`
        : '';
      app.innerHTML = `
        <small>Pregunta ${d.numero} de ${d.total} ${badge}</small>
        <div class="timer" id="timer">⏱ ${d.segundos}s</div>
        ${img}
        <h3>${d.pregunta}</h3>
        <div id="opciones">${botones}</div>
        ${extra}
        <div id="feedback" style="margin-top:12px;font-weight:bold;"></div>`;
      if (d.ya_respondio) {
        document.querySelectorAll('#opciones button').forEach(b => b.disabled = true);
        document.getElementById('feedback').textContent = 'Ya respondiste esta ronda.';
      }
    } else if (d.tipo === 'resultado_propio') {
      document.querySelectorAll('button').forEach(b => b.disabled = true);
      const fb = document.getElementById('feedback');
      if (fb) {
        fb.innerHTML = d.correcta
          ? `🎉 ¡Correcto! Llevas ${d.puntos} puntos.`
          : `❌ ${d.mensaje || 'Incorrecto'}. Llevas ${d.puntos} puntos.`;
      }
    } else if (d.tipo === 'fin_juego') {
      const podio = Object.entries(d.puntajes).sort((a, b) => b[1] - a[1])
        .map(([k, v], i) => `<li>#${i + 1} ${k} — ${v} pts</li>`).join('');
      app.innerHTML = `<h2>🏁 ¡Trivia Finalizada!</h2><ol>${podio}</ol>`;
    } else if (d.tipo === 'reinicio') {
      app.innerHTML = `<h3>El juego se reinició.</h3><p>Esperando a que el profesor inicie la primera pregunta...</p>`;
    }
  };
  ws.onclose = () => { app.innerHTML = '<h3>Desconectado del servidor</h3>'; };
}

function toggle(clave, btn) {
  if (btn.disabled) return;
  const esMultiple = document.querySelector('.btn-ok') !== null;
  if (!esMultiple) {
    document.querySelectorAll('#opciones button').forEach(b => b.disabled = true);
    btn.style.borderColor = '#2563eb';
    ws.send(JSON.stringify({ opciones: [clave] }));
    return;
  }
  if (seleccion.has(clave)) {
    seleccion.delete(clave);
    btn.classList.remove('sel');
  } else {
    seleccion.add(clave);
    btn.classList.add('sel');
  }
}

function enviarMultiple() {
  if (seleccion.size === 0) return alert('Selecciona al menos una opción');
  document.querySelectorAll('#opciones button, .btn-ok').forEach(b => b.disabled = true);
  ws.send(JSON.stringify({ opciones: Array.from(seleccion) }));
}
</script>
</body>
</html>
"""


@app.get("/")
async def vista_alumno():
    return HTMLResponse(HTML_BASE)


@app.get("/tutor")
async def vista_tutor():
    return HTMLResponse(HTML_BASE)


@app.websocket("/ws/tutor")
async def ws_tutor(ws: WebSocket):
    await gestor.conectar_tutor(ws)
    try:
        while True:
            msg = await ws.receive_text()
            if msg == "siguiente":
                await gestor.siguiente_pregunta()
            elif msg == "reiniciar":
                await gestor.reiniciar()
    except WebSocketDisconnect:
        gestor.desconectar(ws)


@app.websocket("/ws/alumno/{nombre}")
async def ws_alumno(ws: WebSocket, nombre: str):
    await gestor.conectar_alumno(ws, nombre)
    try:
        while True:
            payload = await ws.receive_text()
            await gestor.procesar_respuesta(ws, payload)
    except WebSocketDisconnect:
        gestor.desconectar(ws)