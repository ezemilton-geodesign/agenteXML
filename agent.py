import os
import sys
import time
import json
import hashlib
import logging
import requests
import configparser
from pathlib import Path
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple
from queue import Queue
from threading import Thread, Lock
import xml.etree.ElementTree as ET

from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from logging.handlers import RotatingFileHandler
# ============================================================
# CONSTANTES E CAMINHOS
# ============================================================

def get_app_dir() -> Path:
    # Quando empacotado (PyInstaller onefile), sys.executable aponta pro .exe real
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    # Quando rodando como script .py
    return Path(__file__).resolve().parent

BASE_DIR = get_app_dir()
CONFIG_PATH = BASE_DIR / "config.ini"

def _resolve_runtime_paths(base_dir: Path) -> Tuple[Path, Path, Path]:
    """
    Tenta usar ProgramData. Se falhar, cai para base_dir/_runtime.
    Retorna: (STATE_PATH, LOG_DIR, LOG_PATH)
    """
    preferred_root = Path(os.environ.get("PROGRAMDATA", r"C:\ProgramData")) / "AgenteXML"
    fallback_root = base_dir / "_runtime"

    # tenta ProgramData
    try:
        (preferred_root / "logs").mkdir(parents=True, exist_ok=True)
        # só garantir que a raiz existe (logs já garante)
        preferred_root.mkdir(parents=True, exist_ok=True)
        return (
            preferred_root / "state.json",
            preferred_root / "logs",
            preferred_root / "logs" / "agent.log",
        )
    except Exception:
        # fallback local
        (fallback_root / "logs").mkdir(parents=True, exist_ok=True)
        return (
            fallback_root / "state.json",
            fallback_root / "logs",
            fallback_root / "logs" / "agent.log",
        )

STATE_PATH, LOG_DIR, LOG_PATH = _resolve_runtime_paths(BASE_DIR)

# ============================================================
# HELPERS
# ============================================================

def _nome_marcado(path: Path, sufixo: str) -> bool:
    # considera marcado se terminar com "<sufixo>.xml" (case-insensitive)
    return path.name.lower().endswith(f"{sufixo}.xml".lower())

def marcar_arquivo(path: Path, sufixo: str) -> Path:
    """
    Renomeia:
      abc.xml -> abc_i.xml   (ou sufixo configurado)
    """
    sufixo = sufixo.strip()
    if not sufixo:
        return path

    # se já está marcado, não faz nada
    if _nome_marcado(path, sufixo):
        return path

    # só marca .xml
    if path.suffix.lower() != ".xml":
        return path

    novo_nome = f"{path.stem}{sufixo}{path.suffix}"
    destino = path.with_name(novo_nome)

    # evita sobrescrever
    if destino.exists():
        destino = path.with_name(f"{path.stem}{sufixo}_{int(time.time())}{path.suffix}")

    os.replace(str(path), str(destino))
    return destino

def is_marked(p: Path) -> bool:
    # decisão do projeto: marcações _i e _e
    return _nome_marcado(p, "_i") or _nome_marcado(p, "_e")

def count_pending_xml(folder: Path) -> int:
    """Conta XMLs 'crus' (sem _i/_e)"""
    n = 0
    for p in folder.glob("*.xml"):
        if is_marked(p):
            continue
        n += 1
    return n

def rescan_pending(folder: Path, cnpj_ctx: str, debounced, max_enqueue: int = 500) -> int:
    """
    Enfileira até max_enqueue XMLs crus.
    Retorna quantos foram enfileirados.
    """
    enq = 0
    for p in folder.glob("*.xml"):
        if is_marked(p):
            continue
        debounced.put(p, cnpj_ctx)
        enq += 1
        if enq >= max_enqueue:
            break
    return enq

def resgate_ciclo(config, debounced, last_pending_by_folder: Dict[str, int], max_enqueue: int = 500):
    """
    Roda no ciclo de atualização remota.
    Se detectar XMLs crus sobrando (porque watchdog perdeu),
    enfileira um lote e atualiza baseline.
    """
    for emp in config.empresas:
        cnpj = somente_digitos(emp.get("cnpj", ""))
        if not cnpj:
            continue

        pastas = config.get_pastas_empresa(cnpj)
        for pasta in pastas:
            try:
                if not pasta.exists():
                    continue

                key = str(pasta)
                pending_now = count_pending_xml(pasta)

                # Se pasta é nova (não estava no baseline), assume prev=0
                # -> isso garante que uma pasta recém adicionada via config remota
                # tenha seu backlog resgatado no primeiro ciclo.
                pending_prev = last_pending_by_folder.get(key, 0)

                # Regra: se aumentou, ou se é pasta nova com pending>0, resgata.
                if pending_now > 0 and (pending_now > pending_prev or key not in last_pending_by_folder):
                    logging.info(f"[CYCLE-RESCAN] pendentes em {pasta} (cnpj={cnpj}): {pending_prev} -> {pending_now}")
                    enq = rescan_pending(pasta, cnpj, debounced, max_enqueue=max_enqueue)
                    logging.info(f"[CYCLE-RESCAN] enfileirados {enq} XML(s) crus em {pasta} (cnpj={cnpj})")

                last_pending_by_folder[key] = pending_now

            except Exception:
                logging.exception(f"[CYCLE-RESCAN] erro ao avaliar/resgatar {pasta} (cnpj={cnpj})")

def somente_digitos(valor: str) -> str:
    if not valor:
        return ""
    return "".join(ch for ch in str(valor) if ch.isdigit())

def configurar_logging(nivel: str = "INFO"):
    """
    Configura logging com:
    - arquivo em ProgramData (bom para serviço)
    - rotação para não explodir o disco
    - console apenas quando rodando interativo (PowerShell/terminal)
    """
    level = getattr(logging, (nivel or "INFO").upper(), logging.INFO)

    # garante pasta do hookup (ProgramData\AgenteXML\logs)
    try:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
    except Exception:
        pass

    root = logging.getLogger()
    root.setLevel(level)

    # remove handlers anteriores para evitar duplicação
    for h in list(root.handlers):
        root.removeHandler(h)
        try:
            h.close()
        except Exception:
            pass

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")

    # Rotação: 10MB por arquivo, 10 backups (≈100MB)
    file_handler = RotatingFileHandler(
        LOG_PATH,
        maxBytes=10 * 1024 * 1024,
        backupCount=10,
        encoding="utf-8"
    )
    file_handler.setLevel(level)
    file_handler.setFormatter(fmt)
    root.addHandler(file_handler)

    # Console só quando estiver interativo (evita serviço “tentar abrir console”)
    is_interactive = False
    try:
        is_interactive = sys.stdout is not None and sys.stdout.isatty()
    except Exception:
        is_interactive = False

    if is_interactive:
        console_handler = logging.StreamHandler()
        console_handler.setLevel(level)
        console_handler.setFormatter(fmt)
        root.addHandler(console_handler)

    logging.info(f"Logging configurado: nivel={logging.getLevelName(level)} arquivo={LOG_PATH}")

def abrir_arquivo_com_retry(caminho: Path, tentativas: int = 8, espera: float = 0.5):
    for i in range(tentativas):
        try:
            return open(caminho, "rb")
        except PermissionError:
            if i < tentativas - 1:
                time.sleep(espera)
            else:
                raise PermissionError(f"Arquivo em uso: {caminho}")

def calcular_sha1(caminho: Path) -> str:
    sha1 = hashlib.sha1()
    f = abrir_arquivo_com_retry(caminho)
    with f:
        while True:
            chunk = f.read(8192)
            if not chunk:
                break
            sha1.update(chunk)
    return sha1.hexdigest()

def arquivo_estavel(caminho: Path, checks: int = 2, intervalo: float = 0.8) -> bool:
    """
    Considera o arquivo estável quando o tamanho não muda por N checks consecutivos.
    Ajuda muito em Windows/app fiscal que escreve em partes.
    """
    try:
        last_size = -1
        stable_count = 0
        for _ in range(max(1, checks)):
            size = caminho.stat().st_size
            if size == last_size and size > 0:
                stable_count += 1
            else:
                stable_count = 0
            last_size = size
            time.sleep(max(0.1, intervalo))
        return stable_count >= max(0, checks - 1)
    except FileNotFoundError:
        return False
    except Exception:
        return False

def safe_mkdir(p: Path):
    p.mkdir(parents=True, exist_ok=True)


# ============================================================
# CONFIG
# ============================================================

class ConfigAgente:
    def __init__(self):
        self.config = self._carregar_config_local()
        self.config_remota: Dict[str, Any] = {}
        self.empresas: List[Dict[str, Any]] = []
        self.id_agente: Optional[str] = None
        self.ultimo_refresh: float = 0.0

    def _carregar_config_local(self) -> Dict[str, Any]:
        if not CONFIG_PATH.exists():
            raise FileNotFoundError(f"config.ini não encontrado: {CONFIG_PATH}")

        cfg = configparser.ConfigParser()
        cfg.read(CONFIG_PATH, encoding="utf-8")

        # defaults defensivos
        def get(section: str, key: str, default: str = "") -> str:
            return cfg[section].get(key, default).strip() if section in cfg else default

        def getint(section: str, key: str, default: int) -> int:
            try:
                return cfg[section].getint(key, fallback=default)
            except Exception:
                return default

        def getfloat(section: str, key: str, default: float) -> float:
            try:
                return cfg[section].getfloat(key, fallback=default)
            except Exception:
                return default

        def getbool(section: str, key: str, default: bool) -> bool:
            try:
                return cfg[section].getboolean(key, fallback=default)
            except Exception:
                return default

        return {
            "marcar_arquivos": getbool("opcoes", "marcar_arquivos", True),
            "sufixo_enviado": get("opcoes", "sufixo_enviado", "_i"),
            "sufixo_erro": get("opcoes", "sufixo_erro", "_e"),

            "token": get("agente", "token", ""),
            "api_url": get("conexao", "api_url", ""),
            "timeout": getint("conexao", "timeout_segundos", 30),
            "retries": getint("conexao", "retries", 3),

            "log_nivel_local": get("opcoes", "log_nivel", "INFO"),

            "debounce_segundos": getfloat("opcoes", "debounce_segundos", 3.0),
            "estabilidade_checks": getint("opcoes", "estabilidade_checks", 2),
            "estabilidade_intervalo": getfloat("opcoes", "estabilidade_intervalo", 0.8),

        }

    def carregar_config_remota(self) -> bool:
        url = f"{self.config['api_url'].rstrip('/')}/api/config_agente"
        headers = {"Authorization": f"Bearer {self.config['token']}"}

        try:
            resp = requests.get(url, headers=headers, timeout=self.config["timeout"])
            if resp.status_code == 200:
                data = resp.json()
                self.config_remota = data
                self.id_agente = data.get("agente", {}).get("id_agente")
                self.empresas = data.get("empresas", []) or []
                self.ultimo_refresh = time.time()
                logging.info(f"Config remota carregada: {len(self.empresas)} empresas/CNPJs")
                return True

            logging.error(f"Erro ao buscar config remota: {resp.status_code} - {resp.text}")
            return False

        except Exception as e:
            logging.error(f"Falha ao buscar config remota: {e}")
            return False

    def precisa_refresh(self) -> bool:
        if not self.ultimo_refresh:
            return True
        intervalo = self.config_remota.get("configuracoes", {}).get("intervalo_revarredura_segundos", 300)
        try:
            intervalo = int(intervalo)
        except Exception:
            intervalo = 300
        return (time.time() - self.ultimo_refresh) > intervalo

    def is_ativo(self) -> bool:
        return bool(self.config_remota.get("agente", {}).get("ativo", False))

    def get_log_nivel_remoto(self) -> str:
        return self.config_remota.get("configuracoes", {}).get("log_nivel", "INFO")

    def get_extensao(self) -> str:
        return self.config_remota.get("configuracoes", {}).get("extensao", ".xml") or ".xml"

    def get_cnpjs_autorizados(self) -> List[str]:
        return [somente_digitos(emp.get("cnpj", "")) for emp in self.empresas if emp.get("cnpj")]

    def get_config_empresa(self, cnpj: str) -> Optional[Dict[str, Any]]:
        cnpj = somente_digitos(cnpj)
        for emp in self.empresas:
            if somente_digitos(emp.get("cnpj", "")) == cnpj:
                return emp.get("config", {}) or {}
        return None

    def get_pastas_empresa(self, cnpj: str) -> List[Path]:
        cfg = self.get_config_empresa(cnpj)
        if not cfg:
            return []
        pastas = cfg.get("pastas_xml") or []
        out: List[Path] = []
        for p in pastas:
            try:
                if p and str(p).strip():
                    out.append(Path(str(p).strip()))
            except Exception:
                pass
        return out

    def get_dias_retroativos_empresa(self, cnpj: str) -> int:
        cfg = self.get_config_empresa(cnpj) or {}
        val = cfg.get("dias_retroativos", 365)
        try:
            return int(val)
        except Exception:
            return 365

# ============================================================
# STATE
# ============================================================

class StateManager:
    def __init__(self):
        # garante que ProgramData\AgenteXML exista
        try:
            safe_mkdir(STATE_PATH.parent)
        except Exception:
            pass

        self.state = self._carregar_state()
        self._lock = Lock()

    def _carregar_state(self) -> Dict[str, Any]:
        if not STATE_PATH.exists():
            return {"hashes": {}}
        try:
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if "hashes" not in data:
                data["hashes"] = {}
            return data
        except Exception:
            return {"hashes": {}}

    def _salvar_state(self):
        try:
            safe_mkdir(STATE_PATH.parent)
        except Exception:
            pass

        tmp = STATE_PATH.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.state, f, indent=2, ensure_ascii=False)

        os.replace(str(tmp), str(STATE_PATH))

    def ja_enviado(self, hash_sha1: str, cnpj: str) -> bool:
        key = f"{hash_sha1}|{somente_digitos(cnpj)}"
        with self._lock:
            return key in self.state["hashes"]

    def registrar_envio(self, hash_sha1: str, cnpj: str):
        key = f"{hash_sha1}|{somente_digitos(cnpj)}"
        with self._lock:
            self.state["hashes"][key] = datetime.now().isoformat()
            self._salvar_state()

    def limpar_antigos(self, dias: int = 90):
        limite = datetime.now() - timedelta(days=dias)
        removidos = []

        with self._lock:
            for key, data_str in list(self.state["hashes"].items()):
                try:
                    dt = datetime.fromisoformat(str(data_str).replace("Z", "+00:00"))
                    if dt < limite:
                        removidos.append(key)
                except Exception:
                    removidos.append(key)

            for key in removidos:
                self.state["hashes"].pop(key, None)

            if removidos:
                self._salvar_state()

        if removidos:
            logging.info(f"State: removidos {len(removidos)} registros antigos")

# ============================================================
# XML PROCESSOR
# ============================================================

class XMLProcessor:
    @staticmethod
    def parse_xml_basico(caminho: Path) -> Tuple[int, str, str]:
        """
        Retorna: (modelo, cnpj_emitente, cnpj_destinatario)
        """
        try:
            f = abrir_arquivo_com_retry(caminho)
            with f:
                tree = ET.parse(f)
            root = tree.getroot()
        except Exception as e:
            logging.warning(f"Falha ao parse XML {caminho.name}: {e}")
            return 0, "", ""

        ns_any = ".//{*}"

        def find_text(path: str) -> str:
            el = root.find(path)
            return el.text.strip() if el is not None and el.text else ""

        modelo_txt = find_text(f"{ns_any}ide/{ns_any}mod")
        try:
            modelo = int(modelo_txt)
        except Exception:
            modelo = 0

        cnpj_emit = somente_digitos(find_text(f"{ns_any}emit/{ns_any}CNPJ"))
        cnpj_dest = somente_digitos(find_text(f"{ns_any}dest/{ns_any}CNPJ"))
        return modelo, cnpj_emit, cnpj_dest

# ============================================================
# UPLOAD
# ============================================================

class UploadManager:
    def __init__(self, config: ConfigAgente, state: StateManager):
        self.config = config
        self.state = state

    def processar_arquivo(self, caminho: Path, pasta_origem: Path, cnpj_contexto: Optional[str] = None):
        if not caminho.is_file():
            return

        extensao = (self.config.get_extensao() or ".xml").lower()
        if not caminho.name.lower().endswith(extensao):
            return
        suf_enviado = self.config.config.get("sufixo_enviado", "_i")
        suf_erro = self.config.config.get("sufixo_erro", "_e")

        # não reprocessar marcados
        if _nome_marcado(caminho, suf_enviado) or _nome_marcado(caminho, suf_erro):
            return

        # estabilização do arquivo
        if not arquivo_estavel(
            caminho,
            checks=self.config.config["estabilidade_checks"],
            intervalo=self.config.config["estabilidade_intervalo"]
        ):
            logging.debug(f"Arquivo ainda instável: {caminho.name}")
            return

        # retroatividade (usa cnpj do watcher/contexto se existir)
        try:
            dt_mod = datetime.fromtimestamp(caminho.stat().st_mtime)
            enviar_retroativos = bool(self.config.config_remota.get("configuracoes", {}).get("enviar_retroativos", True))
            if not enviar_retroativos:
                dias = 365
                if cnpj_contexto:
                    dias = self.config.get_dias_retroativos_empresa(cnpj_contexto)
                dt_limite = datetime.now() - timedelta(days=dias)
                if dt_mod < dt_limite:
                    logging.debug(f"Ignorado por retroatividade: {caminho.name}")
                    return
        except Exception as e:
            logging.warning(f"Erro ao checar retroatividade {caminho.name}: {e}")

        # hash
        try:
            hash_sha1 = calcular_sha1(caminho)
        except Exception as e:
            logging.error(f"Erro ao calcular hash {caminho.name}: {e}")
            return

        # parse xml
        modelo, cnpj_emit, cnpj_dest = XMLProcessor.parse_xml_basico(caminho)
        if modelo == 0:
            logging.warning(f"Modelo não identificado: {caminho.name}")
            return

        autorizados = set(self.config.get_cnpjs_autorizados())

        # determina envios
        envios: List[Tuple[str, int]] = []  # (cnpj, tipo_nf)
        if modelo in (55, 57, 67):  # NF-e, CT-e, etc.
            if cnpj_emit and cnpj_emit in autorizados:
                envios.append((cnpj_emit, 1))  # Saída
            if cnpj_dest and cnpj_dest in autorizados:
                envios.append((cnpj_dest, 0))  # Entrada
        elif modelo == 65:  # NFC-e
            if cnpj_emit and cnpj_emit in autorizados:
                envios.append((cnpj_emit, 1))

        # remove duplicados (emit == dest em casos raros)
        envios = list(dict.fromkeys(envios))

        if not envios:
            logging.info(f"Nenhum CNPJ autorizado no XML: {caminho.name}")
            return

        # executa envios (precisa concluir todos para mover arquivo)
        resultados = []
        for cnpj_envio, tipo_nf in envios:
            ok = self._enviar_para_servidor(
                caminho=caminho,
                nome=caminho.name,
                hash_sha1=hash_sha1,
                modelo=modelo,
                tipo_nf=tipo_nf,
                cnpj_envio=cnpj_envio,
                pasta_origem=pasta_origem
            )
            resultados.append(ok)

        # mover arquivo conforme sucesso/erro definitivo
        marcar = bool(self.config.config.get("marcar_arquivos", True))
        suf_enviado = self.config.config.get("sufixo_enviado", "_i")
        suf_erro = self.config.config.get("sufixo_erro", "_e")

        if marcar:
            try:
                if all(resultados):
                    novo = marcar_arquivo(caminho, suf_enviado)
                    logging.info(f"Marcado como enviado: {novo.name}")
                else:
                    novo = marcar_arquivo(caminho, suf_erro)
                    logging.warning(f"Marcado como erro: {novo.name}")
            except Exception as e:
                logging.error(f"Falha ao marcar arquivo {caminho.name}: {e}")

    def _enviar_para_servidor(
        self,
        caminho: Path,
        nome: str,
        hash_sha1: str,
        modelo: int,
        tipo_nf: int,
        cnpj_envio: str,
        pasta_origem: Path
    ) -> bool:
        cnpj_envio = somente_digitos(cnpj_envio)

        # idempotência local
        if self.state.ja_enviado(hash_sha1, cnpj_envio):
            logging.debug(f"Já enviado: {nome} (cnpj={cnpj_envio})")
            return True

        url = f"{self.config.config['api_url'].rstrip('/')}/api/xml/upload"
        headers = {
            "Authorization": f"Bearer {self.config.config['token']}",
            "X-CNPJ": cnpj_envio,
            "X-Hash-Sha1": hash_sha1,
        }

        dados_form = {
            "caminho_origem": str(caminho),
            "origem_pasta": str(pasta_origem),
            "nome_arquivo_origem": nome,
            "modelo": str(modelo),
            "tipo_nf": str(tipo_nf),
        }

        for tentativa in range(1, self.config.config["retries"] + 1):
            try:
                f = abrir_arquivo_com_retry(caminho)
                with f:
                    files = {"arquivo_xml": (nome, f, "application/xml")}
                    resp = requests.post(
                        url,
                        headers=headers,
                        data=dados_form,
                        files=files,
                        timeout=self.config.config["timeout"]
                    )

                if resp.status_code == 200:
                    # pode ser success ou duplicate
                    try:
                        payload = resp.json()
                    except Exception:
                        payload = {}

                    if payload.get("success") is True or payload.get("status") == "duplicate":
                        msg_tipo = "Entrada" if tipo_nf == 0 else "Saída"
                        logging.info(f"Upload OK: {nome} cnpj={cnpj_envio} modelo={modelo} tipo={msg_tipo} ({payload.get('status','success')})")
                        self.state.registrar_envio(hash_sha1, cnpj_envio)
                        return True

                    logging.warning(f"Servidor retornou 200 mas sem sucesso: {nome} -> {payload}")
                else:
                    logging.error(f"HTTP {resp.status_code} ao enviar {nome} cnpj={cnpj_envio}: {resp.text}")

            except PermissionError:
                logging.warning(f"Arquivo em uso no envio (tentativa {tentativa}): {nome}")
                time.sleep(2 * tentativa)
            except Exception as e:
                logging.error(f"Erro tentativa {tentativa} ({nome} cnpj={cnpj_envio}): {e}")
                time.sleep(2 * tentativa)

        logging.error(f"Falha definitiva: {nome} cnpj={cnpj_envio} após {self.config.config['retries']} tentativas")
        return False

# ============================================================
# WATCHDOG
# ============================================================

class DebouncedQueue:
    """
    Debounce + agendamento (delay) antes de colocar na fila real.
    Ideia: o watchdog captura o nome do arquivo na hora,
    mas só manda pro worker quando o Windows já terminou de copiar.

    - debounce: evita flood de eventos repetidos
    - delay_processamento: espera um tempo antes de enfileirar de fato
    - re-agenda: se o mesmo arquivo disparar evento de novo, empurra o horário pra frente
    """
    def __init__(self, fila: Queue, debounce_segundos: float, delay_processamento: float = 2.0, poll_interval: float = 0.5):
        self.fila = fila
        self.debounce = max(0.1, float(debounce_segundos))
        self.delay = max(0.0, float(delay_processamento))
        self.poll_interval = max(0.1, float(poll_interval))

        self._last_event: Dict[str, float] = {}          # debounce por caminho
        self._scheduled: Dict[str, Tuple[float, str]] = {}  # caminho -> (quando_enfileirar, cnpj_contexto)

        self._lock = Lock()
        self._stop = False

    def put(self, caminho: Path, cnpj_contexto: str):
        key = str(caminho)
        now = time.time()

        with self._lock:
            # debounce de eventos repetidos
            last = self._last_event.get(key, 0.0)
            if (now - last) < self.debounce:
                # mesmo dentro do debounce, ainda assim empurra o agendamento pra frente
                # para esperar o "fim" da escrita/cópia
                due = now + self.delay
                self._scheduled[key] = (due, cnpj_contexto)
                return

            self._last_event[key] = now

            # agenda para o futuro
            due = now + self.delay
            self._scheduled[key] = (due, cnpj_contexto)

    def start(self):
        t = Thread(target=self._dispatcher_loop, daemon=True)
        t.start()
        self._thread = t

    def stop(self):
        self._stop = True
        t = getattr(self, "_thread", None)
        if t:
            try:
                t.join(timeout=2)
            except Exception:
                pass

    def _dispatcher_loop(self):
        while not self._stop:
            now = time.time()
            ready: List[Tuple[str, str]] = []

            with self._lock:
                # coleta itens vencidos
                for key, (due, cnpj) in list(self._scheduled.items()):
                    if due <= now:
                        ready.append((key, cnpj))
                        self._scheduled.pop(key, None)

            # enfileira fora do lock
            for key, cnpj in ready:
                try:
                    self.fila.put((Path(key), cnpj))
                except Exception:
                    pass

            time.sleep(self.poll_interval)

class MultiWatcher:
    def __init__(self, config: ConfigAgente, debounced: DebouncedQueue):
        self.config = config
        self.debounced = debounced
        self.observers: List[Observer] = []
        self.pastas_monitoradas: set[str] = set()

    def iniciar(self):
        for emp in self.config.empresas:
            cnpj = somente_digitos(emp.get("cnpj", ""))
            if not cnpj:
                continue
            for pasta in self.config.get_pastas_empresa(cnpj):
                self._adicionar_watcher(pasta, cnpj)

    def _adicionar_watcher(self, pasta_path: Path, cnpj: str):
        if not pasta_path.exists():
            logging.warning(f"Pasta não existe: {pasta_path} (cnpj={cnpj})")
            return

        pasta_str = str(pasta_path)
        if pasta_str in self.pastas_monitoradas:
            return

        try:
            observer = Observer()
            handler = XMLHandler(self.debounced, cnpj)
            observer.schedule(handler, pasta_str, recursive=False)
            observer.start()

            self.observers.append(observer)
            self.pastas_monitoradas.add(pasta_str)
            logging.info(f"Monitorando: {pasta_path} (cnpj={cnpj})")

        except Exception as e:
            logging.error(f"Erro ao monitorar {pasta_path}: {e}")

    def atualizar(self):
        self.parar()
        self.pastas_monitoradas.clear()
        self.iniciar()

    def parar(self):
        for observer in self.observers:
            try:
                observer.stop()
                observer.join()
            except Exception:
                pass
        self.observers.clear()
        self.pastas_monitoradas.clear()


class XMLHandler(FileSystemEventHandler):
    def __init__(self, debounced: DebouncedQueue, cnpj_contexto: str):
        self.debounced = debounced
        self.cnpj_contexto = cnpj_contexto

    def _enqueue_if_valid(self, path: str):
        p = Path(path)

        # só arquivos
        if p.is_dir():
            return

        # só .xml
        if p.suffix.lower() != ".xml":
            return

        # ignora arquivos já marcados
        if _nome_marcado(p, "_i") or _nome_marcado(p, "_e"):
            return

        self.debounced.put(p, self.cnpj_contexto)

    def on_created(self, event):
        if event.is_directory:
            return
        self._enqueue_if_valid(event.src_path)

    def on_modified(self, event):
        if event.is_directory:
            return
        self._enqueue_if_valid(event.src_path)

    def on_moved(self, event):
        # quando algo é movido/renomeado para dentro da pasta monitorada
        if getattr(event, "is_directory", False):
            return
        # dest_path é o caminho final
        self._enqueue_if_valid(event.dest_path)

# ============================================================
# WORKER
# ============================================================

def worker_processamento(fila: Queue, config: ConfigAgente, state: StateManager):
    uploader = UploadManager(config, state)
    while True:
        item = fila.get()
        if item is None:
            break

        caminho, cnpj_contexto = item
        try:
            uploader.processar_arquivo(caminho, caminho.parent, cnpj_contexto=cnpj_contexto)
        except Exception as e:
            logging.error(f"Erro no processamento de {caminho}: {e}")
        finally:
            fila.task_done()

# ============================================================
# MAIN
# ============================================================

def varredura_inicial(fila: Queue, config: ConfigAgente):
    extensao = (config.get_extensao() or ".xml").lower()

    sufixo_enviado = config.config.get("sufixo_enviado", "_i")
    sufixo_erro = config.config.get("sufixo_erro", "_e")

    for emp in config.empresas:
        cnpj = somente_digitos(emp.get("cnpj", ""))
        if not cnpj:
            continue

        pastas = config.get_pastas_empresa(cnpj)
        for pasta in pastas:
            if not pasta.exists():
                continue

            for arquivo in pasta.glob(f"*{extensao}"):

                # ignora arquivos já marcados
                if _nome_marcado(arquivo, sufixo_enviado) or _nome_marcado(arquivo, sufixo_erro):
                    continue

                fila.put((arquivo, cnpj))

def main():
    config = ConfigAgente()
    state = StateManager()

    # logging inicial (local)
    configurar_logging(config.config["log_nivel_local"])
    logging.info("=== Agente XML Iniciado ===")

    if not config.config["token"] or not config.config["api_url"]:
        logging.error("config.ini inválido: token/api_url ausentes.")
        return

    # config remota obrigatória
    if not config.carregar_config_remota():
        logging.error("Não foi possível carregar configuração remota. Verifique token e conexão.")
        return

    if not config.is_ativo():
        logging.error("Agente inativo no servidor.")
        return

    # aplicar log_nivel remoto se vier
    configurar_logging(config.get_log_nivel_remoto())

    logging.info(f"Agente ID: {config.id_agente}")
    logging.info(f"Empresas/CNPJs configurados: {len(config.empresas)}")
    for emp in config.empresas:
        logging.info(f"  - {emp.get('nome_empresa','')} ({emp.get('cnpj','')})")

    fila = Queue()
    debounced = DebouncedQueue(
        fila,
        debounce_segundos=config.config["debounce_segundos"],
        delay_processamento=2.0,  # <<-- ajuste aqui (ex: 1.0, 2.0, 3.0)
        poll_interval=0.5
    )
    debounced.start()

    worker = Thread(target=worker_processamento, args=(fila, config, state), daemon=True)
    worker.start()

    watcher = MultiWatcher(config, debounced)
    watcher.iniciar()

    logging.info("Varredura inicial...")
    varredura_inicial(fila, config)

    # Baseline do resgate por ciclo (pasta -> pendentes)
    # (começa zerado e será alimentado no primeiro refresh; aqui a varredura inicial já enfileira tudo que existe)
    last_pending_by_folder: Dict[str, int] = {}

    # Limite por ciclo (anti-rajada)
    MAX_RESCAN_ENQUEUE = 500

    logging.info("Agente em execução. Ctrl+C para parar.")

    try:
        while True:
            time.sleep(10)

            if config.precisa_refresh():
                logging.info("Atualizando configuração remota...")

                ok = config.carregar_config_remota()
                if ok:
                    watcher.atualizar()
                    configurar_logging(config.get_log_nivel_remoto())

                # Resgate acoplado ao ciclo (5 min, por padrão)
                # Roda mesmo se ok=False, usando a última config válida já carregada (empresas/pastas em memória).
                resgate_ciclo(
                    config=config,
                    debounced=debounced,
                    last_pending_by_folder=last_pending_by_folder,
                    max_enqueue=MAX_RESCAN_ENQUEUE
                )

                state.limpar_antigos()

            if not config.is_ativo():
                logging.error("Agente marcado como inativo no servidor. Encerrando...")
                break

    except KeyboardInterrupt:
        logging.info("Encerrando agente (Ctrl+C)...")
    except Exception as e:
        logging.error(f"Erro fatal no loop principal: {e}")
    finally:
        try:
            debounced.stop()
        except Exception:
            pass

        fila.put(None)
        watcher.parar()
        worker.join(timeout=5)
        logging.info("Agente encerrado.")

if __name__ == "__main__":
    main()
