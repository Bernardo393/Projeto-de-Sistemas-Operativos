#!/usr/bin/env python3
"""Testes de integração isolados para o Passo 7 da Bolsa de Valores."""

from __future__ import annotations

import argparse
import os
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable


ROOT = Path(__file__).resolve().parent
BINARIOS = {
    "servidor_bolsa": ROOT / "servidor_bolsa",
    "corretora": ROOT / "corretora",
    "investidor": ROOT / "investidor",
}
BV_DATA_RAIZ = ROOT / "bvdata.txt"
HOST = "127.0.0.1"
PORTA = 8080
FIFO_CORRETORA_PREFIX = Path("/tmp/fifo_corretora_")
FIFO_INVESTIDOR_PREFIX = Path("/tmp/fifo_investidor_")

PROMPT_MENU = "Escolha uma opção: "
PROMPT_EMPRESA = "Nome da empresa: "
PROMPT_QUANTIDADE = "Quantidade de ações: "
PROMPT_PRECO = "Preço unitário pretendido: "
LOGIN_OK = "Login efetuado com sucesso."

PADRAO_COTACAO = re.compile(
    r"Empresa:\s*(.*?)\s*\|\s*Disponíveis:\s*(-?\d+)\s*"
    r"\|\s*Nominal:\s*([0-9]+(?:\.[0-9]+)?)\s*"
    r"\|\s*Última cotação:\s*([0-9]+(?:\.[0-9]+)?)"
)
PADRAO_ATIVO = re.compile(r"Empresa:\s*(.*?)\s*\|\s*Quantidade:\s*(-?\d+)")
PADRAO_ORDENS = re.compile(
    r"\[(COMPRA|VENDA)\s*\]\s*Ordem:\s*#(\d+)\s*"
    r"\|\s*Empresa:\s*(.*?)\s*\|\s*Qtd:\s*(-?\d+)\s*"
    r"\|\s*Preço (pretendido|definitivo):\s*([0-9]+(?:\.[0-9]+)?)"
)
PADRAO_ID_ORDEM = re.compile(r"Ordem #(\d+)")
PADRAO_RESPOSTA = re.compile(r"\[RESPOSTA DA CORRETORA\]\s*([^\r\n]*)")


class FalhaTeste(AssertionError):
    """Falha de asserção com contexto legível no output do runner."""


def exigir(condicao: bool, mensagem: str) -> None:
    if not condicao:
        raise FalhaTeste(mensagem)


def aguardar_condicao(
    fn: Callable[[], object],
    timeout: float = 5.0,
    intervalo: float = 0.05,
    descricao: str = "",
) -> object:
    """Repete uma probe até obter um valor truthy ou expirar o prazo."""
    deadline = time.monotonic() + timeout
    ultimo_erro: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            resultado = fn()
            if resultado:
                return resultado
        except (OSError, RuntimeError, TimeoutError) as erro:
            ultimo_erro = erro
        time.sleep(min(intervalo, max(0.0, deadline - time.monotonic())))
    detalhe = f" ({ultimo_erro})" if ultimo_erro is not None else ""
    raise TimeoutError(
        f"Timeout à espera de {descricao or 'condição'}{detalhe}"
    )


def verificar_porta_livre() -> None:
    """Falha antes dos testes se outro processo já escutar em 127.0.0.1:8080."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe.settimeout(0.2)
    try:
        resultado = probe.connect_ex((HOST, PORTA))
        if resultado == 0:
            raise FalhaTeste(
                f"A porta TCP {HOST}:{PORTA} já está ocupada por um servidor."
            )
    finally:
        probe.close()

    reserva = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        reserva.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        reserva.bind((HOST, PORTA))
    except OSError as erro:
        raise FalhaTeste(
            f"A porta TCP {HOST}:{PORTA} não está disponível: {erro}"
        ) from erro
    finally:
        reserva.close()


def verificar_prerequisitos() -> None:
    for nome, caminho in BINARIOS.items():
        if not caminho.is_file() or not os.access(caminho, os.X_OK):
            raise FalhaTeste(
                f"Binário obrigatório ausente ou não executável: {caminho} "
                f"({nome}). Compile o projeto antes de executar os testes."
            )
    if not BV_DATA_RAIZ.is_file():
        raise FalhaTeste(f"Ficheiro obrigatório ausente: {BV_DATA_RAIZ}")
    verificar_porta_livre()


@dataclass
class Processo:
    nome: str
    proc: subprocess.Popen[bytes]
    stdout_path: Path | None = None
    stderr_path: Path | None = None
    handles: tuple[object, ...] = ()


class AmbienteBolsa:
    """Recursos de um cenário, sempre confinados a um diretório temporário."""

    _ativos: set["AmbienteBolsa"] = set()

    def __init__(self, cenario: str, prefixos_fifo: Iterable[str] = ()) -> None:
        self.cenario = cenario.lower()
        self.tmpdir: Path | None = None
        self.processos: dict[str, Processo] = {}
        self.prefixos_fifo = set(prefixos_fifo)
        self.fifos_baseline: set[Path] = set()
        self._contador = 0
        self._fechado = False
        self._lock = threading.Lock()

    def __enter__(self) -> "AmbienteBolsa":
        self.tmpdir = Path(
            tempfile.mkdtemp(prefix=f"passo7_{self.cenario}_", dir="/tmp")
        )
        self.fifos_baseline = self._fifos_com_prefixos()
        self._ativos.add(self)
        return self

    def __exit__(self, exc_type, exc, traceback) -> bool:
        try:
            if exc is not None:
                self._imprimir_diagnosticos()
        finally:
            self.limpar()
        return False

    def _exigir_tmpdir(self) -> Path:
        if self.tmpdir is None:
            raise RuntimeError("AmbienteBolsa ainda não foi iniciado.")
        return self.tmpdir

    def _fifos_com_prefixos(self) -> set[Path]:
        caminhos: set[Path] = set()
        for prefixo in self.prefixos_fifo:
            for padrao in (
                f"fifo_corretora_{prefixo}*",
                f"fifo_investidor_{prefixo}*",
            ):
                caminhos.update(Path("/tmp").glob(padrao))
        return caminhos

    def _registar_processo(
        self,
        nome: str,
        proc: subprocess.Popen[bytes],
        stdout_path: Path | None = None,
        stderr_path: Path | None = None,
        handles: tuple[object, ...] = (),
    ) -> Processo:
        with self._lock:
            if self._fechado:
                raise RuntimeError("AmbienteBolsa já foi fechado.")
            self._contador += 1
            chave = f"{nome}_{self._contador}"
            registo = Processo(chave, proc, stdout_path, stderr_path, handles)
            self.processos[chave] = registo
            return registo

    def _lancar_com_logs(self, nome: str, argumentos: list[str]) -> Processo:
        with self._lock:
            if self._fechado:
                raise RuntimeError("AmbienteBolsa já foi fechado.")
            tmpdir = self._exigir_tmpdir()
            self._contador += 1
            chave = f"{nome}_{self._contador}"
            stdout_path = tmpdir / f"{nome}_{self._contador}.stdout"
            stderr_path = tmpdir / f"{nome}_{self._contador}.stderr"
            stdout_handle = stdout_path.open("wb")
            stderr_handle = stderr_path.open("wb")
            try:
                proc = subprocess.Popen(
                    argumentos,
                    cwd=tmpdir,
                    stdin=subprocess.DEVNULL,
                    stdout=stdout_handle,
                    stderr=stderr_handle,
                    bufsize=0,
                )
            except BaseException:
                stdout_handle.close()
                stderr_handle.close()
                raise
            registo = Processo(
                chave,
                proc,
                stdout_path,
                stderr_path,
                (stdout_handle, stderr_handle),
            )
            self.processos[chave] = registo
            return registo

    def iniciar_servidor(
        self,
        linhas_bvdata: Iterable[str] | None = None,
        copiar_ficheiro: str | Path | None = None,
    ) -> Processo:
        tmpdir = self._exigir_tmpdir()
        caminho_bvdata = tmpdir / "bvdata.txt"
        if linhas_bvdata is not None and copiar_ficheiro is not None:
            raise ValueError(
                "Indique linhas_bvdata ou copiar_ficheiro, não ambos."
            )
        if copiar_ficheiro is not None:
            shutil.copyfile(copiar_ficheiro, caminho_bvdata)
        elif linhas_bvdata is not None:
            caminho_bvdata.write_text(
                "".join(
                    linha if linha.endswith("\n") else linha + "\n"
                    for linha in linhas_bvdata
                ),
                encoding="utf-8",
            )
        else:
            shutil.copyfile(BV_DATA_RAIZ, caminho_bvdata)

        registo = self._lancar_com_logs(
            "servidor",
            [str(BINARIOS["servidor_bolsa"]), str(caminho_bvdata)],
        )

        def servidor_pronto() -> bool:
            if registo.proc.poll() is not None:
                raise FalhaTeste(
                    "O servidor terminou durante o arranque com "
                    f"returncode={registo.proc.returncode}."
                )
            try:
                with socket.create_connection((HOST, PORTA), timeout=0.2):
                    pass
            except OSError:
                return False
            return registo.proc.poll() is None

        aguardar_condicao(
            servidor_pronto,
            timeout=5.0,
            descricao="arranque do servidor TCP",
        )
        return registo

    def iniciar_corretora(
        self, id_corretora: str, esperar_pronta: bool = True
    ) -> Processo:
        registo = self._lancar_com_logs(
            f"corretora_{id_corretora}",
            [str(BINARIOS["corretora"]), id_corretora],
        )
        if esperar_pronta:
            tmpdir = self._exigir_tmpdir()
            caminho_log = tmpdir / f"eventos_corretora_{id_corretora}.txt"
            caminho_fifo = Path(f"/tmp/fifo_corretora_{id_corretora}")

            def corretora_pronta() -> bool:
                if registo.proc.poll() is not None:
                    raise FalhaTeste(
                        f"A corretora {id_corretora} terminou durante o "
                        f"arranque com returncode={registo.proc.returncode}."
                    )
                conteudo = (
                    caminho_log.read_text(encoding="utf-8", errors="replace")
                    if caminho_log.exists()
                    else ""
                )
                return (
                    "FIFO público ativo:" in conteudo
                    and caminho_fifo.exists()
                    and registo.proc.poll() is None
                )

            aguardar_condicao(
                corretora_pronta,
                timeout=5.0,
                descricao=f"FIFO público de {id_corretora}",
            )
        return registo

    def parar_processo(
        self,
        registo: Processo,
        confirmar_zero: bool = True,
        timeout: float = 8.0,
    ) -> int:
        proc = registo.proc
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
            try:
                status = proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired as erro:
                raise TimeoutError(
                    f"{registo.nome} não terminou após SIGINT em {timeout:.1f}s"
                ) from erro
        else:
            status = proc.returncode
        if confirmar_zero and status != 0:
            raise FalhaTeste(
                f"{registo.nome} terminou com status {status}, esperado 0."
            )
        return int(status)

    def parar_servidor_e_aguardar(self) -> int:
        with self._lock:
            servidores = [
                item for item in self.processos.values()
                if item.nome.startswith("servidor_")
            ]
        if not servidores:
            raise RuntimeError("Não existe servidor neste cenário.")
        return self.parar_processo(servidores[0], confirmar_zero=True)

    def parar_corretora(self, id_corretora: str) -> int:
        with self._lock:
            candidatos = [
                item for item in self.processos.values()
                if item.nome.startswith(f"corretora_{id_corretora}_")
            ]
        if not candidatos:
            raise RuntimeError(f"Corretora {id_corretora} não lançada.")
        ativos = [item for item in candidatos if item.proc.poll() is None]
        registo = ativos[-1] if ativos else candidatos[-1]
        return self.parar_processo(registo, confirmar_zero=True)

    def esperar_saida(
        self, registo: Processo, timeout: float = 3.0
    ) -> int:
        try:
            status = registo.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired as erro:
            raise TimeoutError(
                f"{registo.nome} não terminou em {timeout:.1f}s."
            ) from erro
        for handle in registo.handles:
            handle.flush()
        return status

    @staticmethod
    def _ler_ficheiro(caminho: Path | None) -> str:
        if caminho is None or not caminho.exists():
            return ""
        return caminho.read_text(encoding="utf-8", errors="replace")

    def _imprimir_diagnosticos(self) -> None:
        print(f"\n--- Diagnóstico do cenário {self.cenario.upper()} ---")
        with self._lock:
            processos = list(self.processos.values())
        for processo in processos:
            print(
                f"[{processo.nome}] pid={processo.proc.pid} "
                f"status={processo.proc.poll()}"
            )
            for tipo, caminho in (
                ("stdout", processo.stdout_path),
                ("stderr", processo.stderr_path),
            ):
                conteudo = self._ler_ficheiro(caminho)
                if conteudo:
                    print(f"[{processo.nome} {tipo}]\n{conteudo}", end="")
        tmpdir = self.tmpdir
        if tmpdir is not None:
            for caminho in sorted(tmpdir.glob("eventos_*.txt")):
                print(
                    f"[{caminho.name}]\n"
                    f"{self._ler_ficheiro(caminho)}",
                    end="",
                )

    def limpar(self) -> None:
        with self._lock:
            if self._fechado:
                return
            self._fechado = True
            processos = list(self.processos.values())
        for processo in reversed(processos):
            proc = processo.proc
            if proc.poll() is None:
                try:
                    proc.send_signal(signal.SIGINT)
                except ProcessLookupError:
                    pass
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    # O fallback SIGKILL é deliberadamente restrito à limpeza.
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                    try:
                        proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        print(
                            f"AVISO: não foi possível recolher pid {proc.pid}.",
                            file=sys.stderr,
                        )
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except (OSError, ValueError):
                        pass
            for handle in processo.handles:
                try:
                    handle.close()
                except (OSError, ValueError):
                    pass

        for caminho in self._fifos_com_prefixos() - self.fifos_baseline:
            try:
                caminho.unlink()
            except FileNotFoundError:
                pass
            except OSError as erro:
                print(
                    f"AVISO: não foi possível remover FIFO {caminho}: {erro}",
                    file=sys.stderr,
                )

        if self.tmpdir is not None:
            shutil.rmtree(self.tmpdir, ignore_errors=False)
            self.tmpdir = None
        self._ativos.discard(self)


class SessaoInvestidor:
    """Cliente interativo persistente, lido por descritor sem readline()."""

    def __init__(
        self,
        ambiente: AmbienteBolsa,
        id_corretora: str,
        id_investidor: str,
    ) -> None:
        self.ambiente = ambiente
        self.id_corretora = id_corretora
        self.id_investidor = id_investidor
        self.proc: subprocess.Popen[bytes] | None = None
        self.stdout_buffer = bytearray()
        self.stderr_buffer = bytearray()
        self.latencias_ms: list[float] = []
        self.fifo_privado: Path | None = None
        self._terminado = False
        self._stdout_eof = False

    def __enter__(self) -> "SessaoInvestidor":
        self.iniciar()
        return self

    def __exit__(self, exc_type, exc, traceback) -> bool:
        return False

    def iniciar(self) -> None:
        if self.proc is not None:
            raise RuntimeError("SessaoInvestidor já foi iniciada.")
        proc = subprocess.Popen(
            [
                str(BINARIOS["investidor"]),
                self.id_corretora,
                self.id_investidor,
            ],
            cwd=self.ambiente._exigir_tmpdir(),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        self.proc = proc
        self.ambiente._registar_processo(
            f"investidor_{self.id_corretora}_{self.id_investidor}",
            proc,
        )
        self.fifo_privado = Path(
            f"/tmp/fifo_investidor_{self.id_corretora}_{proc.pid}"
        )
        arranque = self.ler_ate(PROMPT_MENU, timeout=6.0)
        exigir(
            LOGIN_OK in arranque,
            f"Login de {self.id_investidor} sem confirmação.\n{arranque}",
        )

    def _escrever(self, texto: str) -> None:
        if self.proc is None or self.proc.stdin is None:
            raise RuntimeError("Sessão do investidor não iniciada.")
        try:
            self.proc.stdin.write(texto.encode("utf-8"))
            self.proc.stdin.flush()
        except (BrokenPipeError, OSError) as erro:
            raise RuntimeError(
                f"Falha ao escrever para {self.id_investidor}: {erro}"
            ) from erro

    def _drenar_stderr(self) -> None:
        if self.proc is None or self.proc.stderr is None:
            return
        fd = self.proc.stderr.fileno()
        try:
            prontos, _, _ = select.select([fd], [], [], 0)
            if prontos:
                dados = os.read(fd, 4096)
                if dados:
                    self.stderr_buffer.extend(dados)
        except (OSError, ValueError):
            pass

    def ler_ate(self, marcador: str, timeout: float = 6.0) -> str:
        if self.proc is None or self.proc.stdout is None:
            raise RuntimeError("Sessão do investidor não iniciada.")
        marcador_bytes = marcador.encode("utf-8")
        deadline = time.monotonic() + timeout
        fd = self.proc.stdout.fileno()

        while True:
            indice = self.stdout_buffer.find(marcador_bytes)
            if indice >= 0:
                fim = indice + len(marcador_bytes)
                resultado = bytes(self.stdout_buffer[:fim])
                del self.stdout_buffer[:fim]
                self._drenar_stderr()
                return resultado.decode("utf-8", errors="replace")

            restante = deadline - time.monotonic()
            if restante <= 0:
                raise TimeoutError(
                    f"Timeout à espera do marcador {marcador!r} para "
                    f"{self.id_investidor}. Buffer: "
                    f"{self.stdout_buffer.decode('utf-8', errors='replace')!r}; "
                    f"stderr: {self.stderr_buffer.decode('utf-8', errors='replace')!r}"
                )

            prontos, _, _ = select.select([fd], [], [], min(restante, 0.2))
            if not prontos:
                if self.proc.poll() is not None:
                    self._drenar_stderr()
                    raise RuntimeError(
                        f"{self.id_investidor} terminou com status "
                        f"{self.proc.returncode} antes de {marcador!r}. "
                        f"stdout={self.stdout_buffer.decode('utf-8', errors='replace')!r}; "
                        f"stderr={self.stderr_buffer.decode('utf-8', errors='replace')!r}"
                    )
                continue

            try:
                dados = os.read(fd, 4096)
            except OSError as erro:
                raise RuntimeError(f"Falha a ler stdout: {erro}") from erro
            if not dados:
                self._stdout_eof = True
                self._drenar_stderr()
                raise RuntimeError(
                    f"EOF no stdout de {self.id_investidor} à espera de "
                    f"{marcador!r}. stderr="
                    f"{self.stderr_buffer.decode('utf-8', errors='replace')!r}"
                )
            self.stdout_buffer.extend(dados)

    def _medir_resposta(self, inicio: float) -> tuple[float, str]:
        texto = self.ler_ate(PROMPT_MENU, timeout=8.0)
        latencia = (time.perf_counter() - inicio) * 1000.0
        self.latencias_ms.append(latencia)
        return latencia, texto

    def listar_cotacoes(self) -> tuple[float, dict[str, dict[str, float | int]], str]:
        inicio = time.perf_counter()
        self._escrever("1\n")
        latencia, texto = self._medir_resposta(inicio)
        cotacoes: dict[str, dict[str, float | int]] = {}
        for match in PADRAO_COTACAO.finditer(texto):
            nome, disponiveis, nominal, ultima = match.groups()
            cotacoes[nome.strip()] = {
                "disponiveis": int(disponiveis),
                "nominal": float(nominal),
                "ultima_cotacao": float(ultima),
            }
        return latencia, cotacoes, texto

    def consultar_carteira(self) -> tuple[float, dict[str, int], str]:
        inicio = time.perf_counter()
        self._escrever("2\n")
        latencia, texto = self._medir_resposta(inicio)
        ativos = {
            nome.strip(): int(quantidade)
            for nome, quantidade in PADRAO_ATIVO.findall(texto)
        }
        return latencia, ativos, texto

    def emitir_ordem(
        self,
        tipo: str,
        empresa: str,
        quantidade: int,
        preco: float,
        barreira: threading.Barrier | None = None,
    ) -> tuple[float, bool, int | None, str, str]:
        tipo_normalizado = tipo.upper()
        if tipo_normalizado in ("C", "COMPRA"):
            opcao = "3\n"
        elif tipo_normalizado in ("V", "VENDA"):
            opcao = "4\n"
        else:
            raise ValueError("tipo deve ser C/COMPRA ou V/VENDA.")

        self._escrever(opcao)
        texto = self.ler_ate(PROMPT_EMPRESA, timeout=6.0)
        self._escrever(f"{empresa}\n")
        texto += self.ler_ate(PROMPT_QUANTIDADE, timeout=6.0)
        self._escrever(f"{quantidade}\n")
        texto += self.ler_ate(PROMPT_PRECO, timeout=6.0)
        if barreira is not None:
            barreira.wait(timeout=5.0)
        inicio = time.perf_counter()
        self._escrever(f"{preco:.2f}\n")
        latencia, restante = self._medir_resposta(inicio)
        texto += restante

        respostas = PADRAO_RESPOSTA.findall(texto)
        mensagem = respostas[-1].strip() if respostas else ""
        id_match = PADRAO_ID_ORDEM.search(mensagem)
        id_ordem = int(id_match.group(1)) if id_match else None
        aceite = (
            id_ordem is not None
            and "INVÁLIDA" not in mensagem
            and "rejeitada" not in mensagem.lower()
        )
        return latencia, aceite, id_ordem, mensagem, texto

    def consultar_ordens(
        self,
    ) -> tuple[float, list[dict[str, int | float | str]], list[dict[str, int | float | str]], str]:
        inicio = time.perf_counter()
        self._escrever("5\n")
        latencia, texto = self._medir_resposta(inicio)
        inicio_pendentes = texto.find("--- ORDENS PENDENTES ---")
        inicio_transacoes = texto.find("--- TRANSAÇÕES REALIZADAS ---")
        pendentes: list[dict[str, int | float | str]] = []
        transacoes: list[dict[str, int | float | str]] = []
        for match in PADRAO_ORDENS.finditer(texto):
            tipo, id_ordem, empresa, qtd, classe_preco, preco = match.groups()
            ordem: dict[str, int | float | str] = {
                "tipo": "C" if tipo == "COMPRA" else "V",
                "id_ordem": int(id_ordem),
                "empresa": empresa.strip(),
                "qtd": int(qtd),
                "preco": float(preco),
            }
            if inicio_transacoes >= 0 and match.start() >= inicio_transacoes:
                transacoes.append(ordem)
            elif inicio_pendentes >= 0 and match.start() >= inicio_pendentes:
                pendentes.append(ordem)
        return latencia, pendentes, transacoes, texto

    def terminar(self) -> None:
        if self._terminado:
            return
        if self.proc is None:
            raise RuntimeError("Sessão do investidor não iniciada.")
        self._escrever("6\n")
        if self.proc.stdin is not None:
            self.proc.stdin.close()
        try:
            status = self.proc.wait(timeout=8.0)
        except subprocess.TimeoutExpired as erro:
            raise TimeoutError(
                f"Investidor {self.id_investidor} não terminou após opção 6."
            ) from erro
        exigir(
            status == 0,
            f"Investidor {self.id_investidor} terminou com status {status}.",
        )
        if self.proc.stdout is not None:
            fd = self.proc.stdout.fileno()
            while True:
                prontos, _, _ = select.select([fd], [], [], 0)
                if not prontos:
                    break
                dados = os.read(fd, 4096)
                if not dados:
                    break
                self.stdout_buffer.extend(dados)
        if self.proc.stderr is not None:
            fd = self.proc.stderr.fileno()
            while True:
                prontos, _, _ = select.select([fd], [], [], 0)
                if not prontos:
                    break
                dados = os.read(fd, 4096)
                if not dados:
                    break
                self.stderr_buffer.extend(dados)

        exigir(
            self.fifo_privado is not None
            and aguardar_condicao(
                lambda: not self.fifo_privado.exists(),
                timeout=2.0,
                descricao=f"remoção do FIFO privado de {self.id_investidor}",
            ),
            f"FIFO privado não removido: {self.fifo_privado}",
        )
        self._terminado = True


def executar_investidor_oneshot(
    id_corretora: str,
    id_investidor: str,
    entrada_stdin: str,
    timeout: float = 8.0,
    ambiente: AmbienteBolsa | None = None,
) -> tuple[int, str, str]:
    """Executa um login/menu curto e devolve status, stdout e stderr."""
    if ambiente is None:
        raise ValueError("executar_investidor_oneshot requer um AmbienteBolsa.")
    proc = subprocess.Popen(
        [
            str(BINARIOS["investidor"]),
            id_corretora,
            id_investidor,
        ],
        cwd=ambiente._exigir_tmpdir(),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
    )
    ambiente._registar_processo(
        f"oneshot_{id_corretora}_{id_investidor}",
        proc,
    )
    try:
        stdout, stderr = proc.communicate(
            entrada_stdin.encode("utf-8"),
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as erro:
        # O processo fica registado; a limpeza do ambiente faz SIGINT e,
        # apenas se necessário, SIGKILL no finally.
        raise TimeoutError(
            f"Oneshot {id_investidor} excedeu {timeout:.1f}s."
        ) from erro
    return (
        int(proc.returncode),
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
    )


def _texto_log(ambiente: AmbienteBolsa, nome: str) -> str:
    caminho = ambiente._exigir_tmpdir() / nome
    return caminho.read_text(encoding="utf-8", errors="replace") if caminho.exists() else ""


def _linha_ordem(
    ordens: list[dict[str, int | float | str]],
    id_ordem: int,
) -> dict[str, int | float | str] | None:
    return next((ordem for ordem in ordens if ordem["id_ordem"] == id_ordem), None)


def teste_t1() -> None:
    original_bvdata = BV_DATA_RAIZ.read_bytes()
    linhas = [
        linha for linha in BV_DATA_RAIZ.read_text(encoding="utf-8").splitlines()
        if linha.strip()
    ]
    exigir(bool(linhas), "bvdata.txt não contém empresas.")
    numero_empresas = len(linhas)

    ids = [f"T1C{i}" for i in range(1, 7)] + ["BV"]
    with AmbienteBolsa("t1", prefixos_fifo=ids) as ambiente:
        ambiente.iniciar_servidor(copiar_ficheiro=BV_DATA_RAIZ)
        corretoras = [
            ambiente.iniciar_corretora(f"T1C{i}")
            for i in range(1, 6)
        ]
        exigir(
            all(item.proc.poll() is None for item in corretoras),
            "Nem todas as cinco corretoras ficaram ativas.",
        )
        exigir(
            all(Path(f"/tmp/fifo_corretora_T1C{i}").exists() for i in range(1, 6)),
            "Falta FIFO público de uma das cinco corretoras.",
        )

        for id_corretora in ("T1C6", "BV", "T1C1"):
            rejeitada = ambiente.iniciar_corretora(
                id_corretora, esperar_pronta=False
            )
            status = ambiente.esperar_saida(rejeitada, timeout=4.0)
            exigir(
                status != 0,
                f"{id_corretora} devia ser rejeitada, mas terminou com status 0.",
            )

        with SessaoInvestidor(ambiente, "T1C1", "inv01") as investidor:
            _, cotacoes, texto = investidor.listar_cotacoes()
            exigir(
                len(cotacoes) == numero_empresas,
                f"Listagem devolveu {len(cotacoes)} empresas, "
                f"esperadas {numero_empresas}.\n{texto}",
            )
            investidor.terminar()

        for numero in range(2, 21):
            id_investidor = f"inv{numero:02d}"
            status, stdout, stderr = executar_investidor_oneshot(
                "T1C1",
                id_investidor,
                "6\n",
                ambiente=ambiente,
            )
            exigir(
                status == 0 and LOGIN_OK in stdout,
                f"Login de {id_investidor} falhou: status={status}\n"
                f"stdout={stdout}\nstderr={stderr}",
            )

        status, stdout, stderr = executar_investidor_oneshot(
            "T1C1",
            "inv21",
            "6\n",
            ambiente=ambiente,
        )
        exigir(
            status != 0
            and "Limite máximo de investidores atingido" in stdout + stderr,
            f"inv21 não foi rejeitado corretamente: status={status}\n"
            f"stdout={stdout}\nstderr={stderr}",
        )

        log_servidor = _texto_log(ambiente, "eventos_servidor.txt")
        for trecho in (
            "T1C6",
            "limite máximo atingido",
            "identificador 'BV' reservado",
            "T1C1",
            "identificador duplicado",
        ):
            exigir(
                trecho in log_servidor,
                f"Log do servidor não contém {trecho!r}.\n{log_servidor}",
            )

        for numero in range(1, 6):
            ambiente.parar_corretora(f"T1C{numero}")
        ambiente.parar_servidor_e_aguardar()

    exigir(
        BV_DATA_RAIZ.read_bytes() == original_bvdata,
        "bvdata.txt da raiz foi alterado pelo cenário T1.",
    )
    print(
        f"T1: bvdata real com {numero_empresas} empresas; 5 corretoras "
        "aceites, limite/reservado/duplicado e 20.º/21.º investidor verificados."
    )


def _convergir(
    descricao: str,
    verificar: Callable[[], object],
    timeout: float = 5.0,
) -> object:
    return aguardar_condicao(
        verificar,
        timeout=timeout,
        intervalo=0.05,
        descricao=descricao,
    )


def percentil(valores_ordenados: list[float], p: float) -> float:
    if not valores_ordenados:
        raise ValueError("A lista de valores não pode estar vazia.")
    if not 0 <= p <= 100:
        raise ValueError("O percentil deve estar entre 0 e 100.")
    posicao = (len(valores_ordenados) - 1) * p / 100
    inferior = int(posicao)
    superior = min(inferior + 1, len(valores_ordenados) - 1)
    fracao = posicao - inferior
    return (
        valores_ordenados[inferior]
        + (valores_ordenados[superior] - valores_ordenados[inferior])
        * fracao
    )


def resumo_latencias(amostras: list[float]) -> dict[str, float]:
    if not amostras:
        raise ValueError("É necessária pelo menos uma amostra de latência.")
    ordenadas = sorted(amostras)
    return {
        "media": sum(ordenadas) / len(ordenadas),
        "p50": percentil(ordenadas, 50),
        "p95": percentil(ordenadas, 95),
        "p99": percentil(ordenadas, 99),
        "max": ordenadas[-1],
    }


def ler_vmhwm_kb(pid: int) -> int | None:
    try:
        linhas = Path(f"/proc/{pid}/status").read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for linha in linhas:
        if linha.startswith("VmHWM:"):
            campos = linha.split()
            try:
                return int(campos[1])
            except (IndexError, ValueError):
                return None
    return None


def _juntar_threads(
    threads: list[threading.Thread],
    timeout: float,
    descricao: str,
) -> None:
    deadline = time.monotonic() + timeout
    for thread in threads:
        thread.join(max(0.0, deadline - time.monotonic()))
    ativas = [thread.name for thread in threads if thread.is_alive()]
    exigir(not ativas, f"Threads não terminaram em {descricao}: {ativas}")


def teste_t2() -> None:
    linhas = [
        "Frisa 100 5.00 5.00",
        "Impor 100 5.00 5.00",
        "Hmartins 0 5.00 2.10",
    ]
    ids_fifo = ("T2C1", "T2C2")
    with AmbienteBolsa("t2", prefixos_fifo=ids_fifo) as ambiente:
        ambiente.iniciar_servidor(linhas_bvdata=linhas)
        ambiente.iniciar_corretora("T2C1")
        ambiente.iniciar_corretora("T2C2")
        ana = SessaoInvestidor(ambiente, "T2C1", "ana")
        bruno = SessaoInvestidor(ambiente, "T2C2", "bruno")
        ana.iniciar()
        bruno.iniciar()

        # A: compras contra o mercado primário.
        _, aceite, id_fri_primaria, mensagem, _ = ana.emitir_ordem(
            "C", "Frisa", 100, 5.50
        )
        exigir(aceite and id_fri_primaria is not None, f"Ordem Frisa: {mensagem}")

        def frisa_liquidada() -> bool:
            _, ativos, _ = ana.consultar_carteira()
            _, _, transacoes, _ = ana.consultar_ordens()
            ordem = _linha_ordem(transacoes, id_fri_primaria)
            return (
                ativos.get("Frisa") == 100
                and ordem is not None
                and ordem["qtd"] == 100
                and abs(float(ordem["preco"]) - 5.25) < 0.001
            )

        _convergir("liquidação primária de Frisa", frisa_liquidada)

        _, aceite, id_imp_primaria, mensagem, _ = ana.emitir_ordem(
            "C", "Impor", 10, 5.50
        )
        exigir(aceite and id_imp_primaria is not None, f"Ordem Impor: {mensagem}")

        def ambas_primarias_liquidadas() -> bool:
            _, ativos, _ = ana.consultar_carteira()
            _, _, transacoes, _ = ana.consultar_ordens()
            frisa = _linha_ordem(transacoes, id_fri_primaria)
            impor = _linha_ordem(transacoes, id_imp_primaria)
            return (
                ativos == {"Frisa": 100, "Impor": 10}
                and frisa is not None
                and impor is not None
                and abs(float(impor["preco"]) - 5.25) < 0.001
            )

        _convergir("liquidações primárias de Frisa e Impor", ambas_primarias_liquidadas)

        # B: preço igual, FIFO temporal.
        _, aceite, ord_imp_1, mensagem, _ = ana.emitir_ordem(
            "V", "Impor", 5, 4.00
        )
        exigir(aceite and ord_imp_1 is not None, f"Venda Impor 1: {mensagem}")
        _, aceite, ord_imp_2, mensagem, _ = ana.emitir_ordem(
            "V", "Impor", 5, 4.00
        )
        exigir(aceite and ord_imp_2 is not None, f"Venda Impor 2: {mensagem}")
        _, aceite, compra_imp, mensagem, _ = bruno.emitir_ordem(
            "C", "Impor", 5, 4.00
        )
        exigir(aceite and compra_imp is not None, f"Compra Impor: {mensagem}")

        def fifo_impor_confirmado() -> bool:
            _, ativos_ana, _ = ana.consultar_carteira()
            _, pend_ana, trans_ana, _ = ana.consultar_ordens()
            _, ativos_bruno, _ = bruno.consultar_carteira()
            primeira = _linha_ordem(trans_ana, ord_imp_1)
            segunda = _linha_ordem(pend_ana, ord_imp_2)
            return (
                ativos_ana == {"Frisa": 100, "Impor": 5}
                and ativos_bruno == {"Impor": 5}
                and primeira is not None
                and primeira["qtd"] == 5
                and abs(float(primeira["preco"]) - 4.00) < 0.001
                and segunda is not None
                and segunda["qtd"] == 5
                and _linha_ordem(pend_ana, ord_imp_1) is None
            )

        _convergir("prioridade temporal FIFO de Impor", fifo_impor_confirmado)

        # C: melhor preço, execução parcial e compactação da lista por memmove.
        _, aceite, ord_fri_1, mensagem, _ = ana.emitir_ordem(
            "V", "Frisa", 80, 9.00
        )
        exigir(aceite and ord_fri_1 is not None, f"Venda Frisa 1: {mensagem}")
        _, aceite, ord_fri_2, mensagem, _ = ana.emitir_ordem(
            "V", "Frisa", 20, 4.00
        )
        exigir(aceite and ord_fri_2 is not None, f"Venda Frisa 2: {mensagem}")
        _, aceite, compra_fri_1, mensagem, _ = bruno.emitir_ordem(
            "C", "Frisa", 50, 9.50
        )
        exigir(aceite and compra_fri_1 is not None, f"Compra Frisa 1: {mensagem}")

        def frisa_parcial_confirmada() -> bool:
            _, ativos_ana, _ = ana.consultar_carteira()
            _, pend_ana, trans_ana, _ = ana.consultar_ordens()
            _, ativos_bruno, _ = bruno.consultar_carteira()
            liquidadas = [
                item for item in trans_ana
                if item["id_ordem"] in (ord_fri_1, ord_fri_2)
            ]
            pendente = _linha_ordem(pend_ana, ord_fri_1)
            return (
                ativos_ana == {"Frisa": 50, "Impor": 5}
                and ativos_bruno == {"Impor": 5, "Frisa": 50}
                and len(liquidadas) == 2
                and [item["id_ordem"] for item in liquidadas]
                    == [ord_fri_2, ord_fri_1]
                and liquidadas[0]["qtd"] == 20
                and abs(float(liquidadas[0]["preco"]) - 6.75) < 0.001
                and liquidadas[1]["qtd"] == 30
                and abs(float(liquidadas[1]["preco"]) - 9.25) < 0.001
                and pendente is not None
                and pendente["qtd"] == 50
            )

        _convergir("preenchimento parcial de Frisa", frisa_parcial_confirmada)

        _, aceite, compra_fri_2, mensagem, _ = bruno.emitir_ordem(
            "C", "Frisa", 50, 9.50
        )
        exigir(aceite and compra_fri_2 is not None, f"Compra Frisa 2: {mensagem}")

        def frisa_totalmente_liquidada() -> bool:
            _, ativos_ana, _ = ana.consultar_carteira()
            _, pend_ana, trans_ana, _ = ana.consultar_ordens()
            _, ativos_bruno, _ = bruno.consultar_carteira()
            preenchimentos = [
                item for item in trans_ana
                if item["id_ordem"] == ord_fri_1
            ]
            return (
                ativos_ana == {"Impor": 5}
                and ativos_bruno == {"Impor": 5, "Frisa": 100}
                and _linha_ordem(pend_ana, ord_fri_1) is None
                and len(preenchimentos) == 2
                and [item["qtd"] for item in preenchimentos] == [30, 50]
                and sum(int(item["qtd"]) for item in preenchimentos) == 80
                and abs(float(preenchimentos[-1]["preco"]) - 9.25) < 0.001
            )

        _convergir("liquidação final de Frisa e remoção por memmove", frisa_totalmente_liquidada)

        # D: fechar clientes/corretoras antes do SIGINT no servidor.
        ana.terminar()
        bruno.terminar()
        ambiente.parar_corretora("T2C1")
        ambiente.parar_corretora("T2C2")
        ambiente.parar_servidor_e_aguardar()

        bvdata_tmp = ambiente._exigir_tmpdir() / "bvdata.txt"
        persistido = [
            linha.strip()
            for linha in bvdata_tmp.read_text(encoding="utf-8").splitlines()
            if linha.strip()
        ]
        esperado = [
            "Frisa 0 5.00 9.25",
            "Impor 90 5.00 4.00",
            "Hmartins 0 5.00 2.10",
        ]
        exigir(
            persistido == esperado,
            "Persistência final inesperada.\n"
            f"Esperado: {esperado!r}\nObtido: {persistido!r}",
        )

    print(
        "T2: mercado primário, FIFO preço-tempo, execução parcial, "
        "memmove e persistência verificados."
    )


def teste_t3() -> None:
    with AmbienteBolsa("t3", prefixos_fifo=("T3C1",)) as ambiente:
        ambiente.iniciar_servidor(linhas_bvdata=["Frisa 100 5.00 5.00"])
        ambiente.iniciar_corretora("T3C1")

        inicial = SessaoInvestidor(ambiente, "T3C1", "vendedor")
        inicial.iniciar()
        _, aceite, id_compra, mensagem, _ = inicial.emitir_ordem(
            "C", "Frisa", 50, 5.50
        )
        exigir(aceite and id_compra is not None, f"Compra inicial: {mensagem}")
        _convergir(
            "compra inicial de vendedor",
            lambda: inicial.consultar_carteira()[1] == {"Frisa": 50},
        )
        inicial.terminar()

        sessoes = [
            SessaoInvestidor(ambiente, "T3C1", "vendedor")
            for _ in range(5)
        ]
        for sessao in sessoes:
            sessao.iniciar()

        barreira = threading.Barrier(5)
        resultados: list[tuple[float, bool, int | None, str, str] | None] = [
            None
        ] * 5
        erros: list[str] = []

        def submeter(indice: int) -> None:
            try:
                resultados[indice] = sessoes[indice].emitir_ordem(
                    "V", "Frisa", 20, 8.00, barreira=barreira
                )
            except BaseException as erro:
                erros.append(f"{indice}: {erro}")

        threads = [
            threading.Thread(
                target=submeter,
                args=(indice,),
                name=f"T3-venda-{indice}",
            )
            for indice in range(5)
        ]
        for thread in threads:
            thread.start()
        _juntar_threads(threads, timeout=10.0, descricao="submissão concorrente T3")
        exigir(not erros, f"Exceções nas vendas concorrentes: {erros}")

        concluido = [resultado for resultado in resultados if resultado is not None]
        aceites = [resultado for resultado in concluido if resultado[1]]
        rejeitados = [resultado for resultado in concluido if not resultado[1]]
        exigir(
            len(concluido) == 5
            and len(aceites) == 2
            and len(rejeitados) == 3
            and all(
                "Venda rejeitada" in resultado[3]
                for resultado in rejeitados
            ),
            f"Resultados inesperados nas 5 vendas: {resultados!r}",
        )

        _, ativos, _ = sessoes[0].consultar_carteira()
        _, pendentes, _, _ = sessoes[0].consultar_ordens()
        vendas_20 = [
            ordem for ordem in pendentes
            if ordem["tipo"] == "V"
            and ordem["empresa"] == "Frisa"
            and ordem["qtd"] == 20
        ]
        exigir(
            ativos == {"Frisa": 50} and len(vendas_20) == 2,
            f"Saldo/ordens após concorrência inesperados: {ativos}, {vendas_20}",
        )

        _, aceite_11, _, msg_11, _ = sessoes[0].emitir_ordem(
            "V", "Frisa", 11, 8.00
        )
        _, aceite_10, _, msg_10, _ = sessoes[0].emitir_ordem(
            "V", "Frisa", 10, 8.00
        )
        exigir(
            not aceite_11 and "Venda rejeitada" in msg_11,
            f"A venda adicional de 11 ações devia ser rejeitada: {msg_11}",
        )
        exigir(aceite_10, f"A venda adicional de 10 ações devia ser aceite: {msg_10}")

        for sessao in sessoes:
            sessao.terminar()
        ambiente.parar_corretora("T3C1")
        ambiente.parar_servidor_e_aguardar()

    print(
        "T3: concorrência sem double-spending; 2 vendas de 20 aceites, "
        "3 rejeitadas e saldo reservado corretamente."
    )


def teste_t4() -> None:
    linhas = [
        "Hmartins 0 5.00 2.10",
        "Impor 100 5.00 5.00",
    ]
    with AmbienteBolsa("t4", prefixos_fifo=("T4C1",)) as ambiente:
        ambiente.iniciar_servidor(linhas_bvdata=linhas)
        ambiente.iniciar_corretora("T4C1")
        inv_pend = SessaoInvestidor(ambiente, "T4C1", "inv_pend")
        inv_hist = SessaoInvestidor(ambiente, "T4C1", "inv_hist")
        inv_pend.iniciar()
        inv_hist.iniciar()

        for indice in range(30):
            preco = 1.01 + indice / 100
            _, aceite, _, mensagem, _ = inv_pend.emitir_ordem(
                "C", "Hmartins", 1, preco
            )
            exigir(aceite, f"Compra pendente {indice + 1} rejeitada: {mensagem}")
        _, aceite, _, mensagem, _ = inv_pend.emitir_ordem(
            "C", "Hmartins", 1, 1.31
        )
        exigir(
            not aceite and "Limite de ordens pendentes atingido" in mensagem,
            f"A 31.ª ordem não foi rejeitada pelo limite: {mensagem}",
        )
        _, pendentes, _, _ = inv_pend.consultar_ordens()
        exigir(
            len(pendentes) == 30,
            f"Esperadas 30 ordens pendentes, obtidas {len(pendentes)}.",
        )

        ids_submetidos: list[int] = []
        for lote, quantidade in enumerate((20, 15), start=1):
            for _ in range(quantidade):
                _, aceite, id_ordem, mensagem, _ = inv_hist.emitir_ordem(
                    "C", "Impor", 1, 5.50
                )
                exigir(
                    aceite and id_ordem is not None,
                    f"Compra do lote {lote} rejeitada: {mensagem}",
                )
                ids_submetidos.append(id_ordem)
            esperado_ativos = 20 if lote == 1 else 35

            def lote_liquidado() -> bool:
                _, ativos, _ = inv_hist.consultar_carteira()
                _, ordens_pendentes, _, _ = inv_hist.consultar_ordens()
                return (
                    ativos.get("Impor", 0) == esperado_ativos
                    and len(ordens_pendentes) == 0
                )

            _convergir(
                f"liquidação do lote {lote} de compras de Impor",
                lote_liquidado,
            )

        _, _, transacoes, _ = inv_hist.consultar_ordens()
        ids_transacoes = [int(item["id_ordem"]) for item in transacoes]
        exigir(
            len(transacoes) == 30
            and ids_transacoes == ids_submetidos[-30:],
            "A janela de 30 transações não preservou as 30 mais recentes "
            f"pela ordem de submissão: {ids_transacoes!r}",
        )

        inv_pend.terminar()
        inv_hist.terminar()
        ambiente.parar_corretora("T4C1")
        ambiente.parar_servidor_e_aguardar()

    print(
        "T4: limite de 30 ordens pendentes e janela deslizante das 30 "
        "transações mais recentes verificados."
    )


def teste_t5() -> None:
    prefixo_cancelamento = (
        "Cancelamento por desconexão: 10 ordens órfãs removidas "
        "da corretora 'T5C1'."
    )
    with AmbienteBolsa(
        "t5", prefixos_fifo=("T5C1", "T5C2")
    ) as ambiente:
        ambiente.iniciar_servidor(
            linhas_bvdata=["Hmartins 5 10.00 10.00"]
        )
        corretora_antiga = ambiente.iniciar_corretora("T5C1")
        corretora_t5c2 = ambiente.iniciar_corretora("T5C2")

        vendedor_h = SessaoInvestidor(ambiente, "T5C2", "vendedor_h")
        vendedor_h.iniciar()
        _, aceite, _, mensagem, _ = vendedor_h.emitir_ordem(
            "C", "Hmartins", 5, 10.00
        )
        exigir(aceite, f"Compra inicial de Hmartins: {mensagem}")
        _convergir(
            "esgotamento do mercado primário de Hmartins",
            lambda: vendedor_h.consultar_carteira()[1] == {"Hmartins": 5},
        )

        comprador_old = SessaoInvestidor(
            ambiente, "T5C1", "comprador_old"
        )
        comprador_old.iniciar()
        for indice in range(10):
            preco = 3.01 + indice / 100
            _, aceite, _, mensagem, _ = comprador_old.emitir_ordem(
                "C", "Hmartins", 1, preco
            )
            exigir(
                aceite,
                f"Ordem antiga {indice + 1} rejeitada: {mensagem}",
            )

        trecho_validas = "Ordem VÁLIDA [T5C1/comprador_old]"
        _convergir(
            "registo das 10 ordens antigas de T5C1",
            lambda: _texto_log(ambiente, "eventos_servidor.txt").count(
                trecho_validas
            ) == 10,
        )
        corretora_antiga.proc.kill()
        exigir(
            corretora_antiga.proc.wait(timeout=3.0) == -signal.SIGKILL,
            "T5C1 não terminou com SIGKILL.",
        )

        log_corretora = (
            ambiente._exigir_tmpdir() / "eventos_corretora_T5C1.txt"
        )
        log_corretora.unlink(missing_ok=True)
        deadline_retry = time.monotonic() + 2.0
        corretora_nova: Processo | None = None
        while corretora_nova is None:
            try:
                corretora_nova = ambiente.iniciar_corretora("T5C1")
            except FalhaTeste as erro:
                log_servidor = _texto_log(ambiente, "eventos_servidor.txt")
                if "identificador duplicado" not in log_servidor:
                    raise
                restante = deadline_retry - time.monotonic()
                if restante <= 0:
                    raise TimeoutError(
                        "T5C1 continuou duplicada após 2.0s."
                    ) from erro
                _convergir(
                    "desconexão da corretora antiga antes da reconexão",
                    lambda: prefixo_cancelamento
                    in _texto_log(ambiente, "eventos_servidor.txt"),
                    timeout=restante,
                )
                log_corretora.unlink(missing_ok=True)

        comprador_old.terminar()
        comprador_new = SessaoInvestidor(
            ambiente, "T5C1", "comprador_new"
        )
        comprador_new.iniciar()
        _, aceite, id_ord_nova, mensagem, _ = comprador_new.emitir_ordem(
            "C", "Hmartins", 5, 2.00
        )
        exigir(
            aceite and id_ord_nova is not None,
            f"Nova ordem de compra rejeitada: {mensagem}",
        )
        _convergir(
            "cancelamento das ordens órfãs de T5C1",
            lambda: prefixo_cancelamento
            in _texto_log(ambiente, "eventos_servidor.txt"),
        )

        _, aceite, id_venda, mensagem, _ = vendedor_h.emitir_ordem(
            "V", "Hmartins", 5, 2.00
        )
        exigir(
            aceite and id_venda is not None,
            f"Venda final de Hmartins rejeitada: {mensagem}",
        )

        def negocio_novo_confirmado() -> bool:
            _, ativos_comprador, _ = comprador_new.consultar_carteira()
            _, _, trans_comprador, _ = comprador_new.consultar_ordens()
            _, ativos_vendedor, _ = vendedor_h.consultar_carteira()
            transacao = _linha_ordem(trans_comprador, id_ord_nova)
            return (
                ativos_comprador == {"Hmartins": 5}
                and ativos_vendedor == {}
                and transacao is not None
                and transacao["qtd"] == 5
                and abs(float(transacao["preco"]) - 2.00) < 0.001
            )

        _convergir(
            "negócio da nova ordem após purga de órfãs",
            negocio_novo_confirmado,
        )

        comprador_new.terminar()
        vendedor_h.terminar()
        exigir(
            corretora_nova.proc.poll() is None
            and corretora_t5c2.proc.poll() is None,
            "T5C1 e T5C2 devem estar ativas antes do SIGINT ao servidor.",
        )
        ambiente.parar_servidor_e_aguardar()

        deadline_saida = time.monotonic() + 5.0
        for processo in (corretora_nova, corretora_t5c2):
            status = ambiente.esperar_saida(
                processo,
                timeout=max(0.0, deadline_saida - time.monotonic()),
            )
            exigir(
                status == 0,
                f"{processo.nome} terminou com status {status} após EOF da BV.",
            )
        _convergir(
            "remoção dos FIFOs públicos após EOF da BV",
            lambda: all(
                not Path(f"/tmp/fifo_corretora_T5C{i}").exists()
                for i in (1, 2)
            ),
            timeout=max(0.0, deadline_saida - time.monotonic()),
        )

    print(
        "T5: SIGKILL, purga de 10 ordens órfãs, isolamento de sessão e "
        "encerramento das corretoras por EOF verificados."
    )


def teste_t6() -> None:
    empresas = ["EmpA", "EmpB", "EmpC", "EmpD", "EmpE"]
    linhas = [f"{empresa} 200 10.00 10.00" for empresa in empresas]
    ids_corretoras = [f"T6C{i}" for i in range(1, 6)]
    with AmbienteBolsa(
        "t6", prefixos_fifo=ids_corretoras
    ) as ambiente:
        ambiente.iniciar_servidor(linhas_bvdata=linhas)
        for id_corretora in ids_corretoras:
            ambiente.iniciar_corretora(id_corretora)

        sessoes: list[SessaoInvestidor] = []
        for indice in range(20):
            sessao = SessaoInvestidor(
                ambiente,
                f"T6C{indice // 4 + 1}",
                f"inv{indice % 4}",
            )
            sessao.iniciar()
            sessoes.append(sessao)

        barreira = threading.Barrier(20)
        ordens_aceites = [0] * 20
        erros: list[str] = []

        def executar_fluxo(indice: int) -> None:
            sessao = sessoes[indice]
            primeira = indice % 5
            segunda = (indice + 1) % 5
            try:
                barreira.wait(timeout=5.0)
                for empresa_idx in (primeira, segunda):
                    _, aceite, id_ordem, mensagem, _ = sessao.emitir_ordem(
                        "C", empresas[empresa_idx], 5, 11.00
                    )
                    exigir(
                        aceite and id_ordem is not None,
                        f"Compra inicial de {empresas[empresa_idx]}: {mensagem}",
                    )

                def carteira_inicial_pronta() -> bool:
                    ativos = sessao.consultar_carteira()[1]
                    return (
                        ativos.get(empresas[primeira], 0) >= 5
                        and ativos.get(empresas[segunda], 0) >= 5
                    )

                _convergir(
                    f"carteira inicial de inv{indice}",
                    carteira_inicial_pronta,
                    timeout=8.0,
                )

                ordens: list[tuple[str, str, int, float]] = []
                if indice % 2 == 0:
                    ordens.extend(
                        (
                            ("V", empresas[primeira], 3, 9.50),
                            ("C", empresas[(indice + 2) % 5], 3, 10.50),
                        )
                    )
                else:
                    ordens.extend(
                        (
                            ("C", empresas[(indice - 1) % 5], 3, 10.50),
                            ("V", empresas[(indice + 1) % 5], 3, 9.50),
                        )
                    )
                ordens.append(("C", empresas[(indice + 3) % 5], 2, 11.00))
                for tipo, empresa, quantidade, preco in ordens:
                    _, aceite, id_ordem, mensagem, _ = sessao.emitir_ordem(
                        tipo, empresa, quantidade, preco
                    )
                    exigir(
                        aceite and id_ordem is not None,
                        f"Ordem {tipo} de {empresa} rejeitada: {mensagem}",
                    )
                ordens_aceites[indice] = 5
            except BaseException as erro:
                erros.append(f"inv{indice}: {erro}")

        threads = [
            threading.Thread(
                target=executar_fluxo,
                args=(indice,),
                name=f"T6-investidor-{indice}",
            )
            for indice in range(20)
        ]
        for thread in threads:
            thread.start()
        _juntar_threads(threads, timeout=20.0, descricao="fluxos concorrentes T6")
        exigir(not erros, f"Falhas nas threads de T6: {erros}")
        exigir(
            sum(ordens_aceites) == 100 and all(valor == 5 for valor in ordens_aceites),
            f"Nem todas as 100 ordens foram aceites: {ordens_aceites!r}",
        )

        carteiras_finais: list[dict[str, int]] = []

        def conservacao_final() -> bool:
            sem_compras_pendentes = all(
                not any(
                    ordem["tipo"] == "C"
                    for ordem in sessao.consultar_ordens()[1]
                )
                for sessao in sessoes
            )
            if not sem_compras_pendentes:
                return False
            carteiras = [
                sessao.consultar_carteira()[1] for sessao in sessoes
            ]
            cotacoes = sessoes[0].listar_cotacoes()[1]
            if not all(empresa in cotacoes for empresa in empresas):
                return False
            conservada = all(
                int(cotacoes[empresa]["disponiveis"])
                + sum(carteira.get(empresa, 0) for carteira in carteiras)
                == 200
                for empresa in empresas
            )
            if conservada:
                carteiras_finais.clear()
                carteiras_finais.extend(carteiras)
            return conservada

        _convergir(
            "lei de conservação para as cinco empresas",
            conservacao_final,
            timeout=10.0,
        )

        for sessao in sessoes:
            sessao.terminar()
        for id_corretora in ids_corretoras:
            ambiente.parar_corretora(id_corretora)
        ambiente.parar_servidor_e_aguardar()

        log_servidor = _texto_log(ambiente, "eventos_servidor.txt")
        exigir(
            "inativada" not in log_servidor.casefold(),
            f"Uma corretora foi inativada durante T6.\n{log_servidor}",
        )
        exigir(
            "vendedor=T6C" in log_servidor,
            "Não foram encontrados negócios secundários de corretoras T6.\n"
            f"{log_servidor}",
        )

        bvdata_tmp = ambiente._exigir_tmpdir() / "bvdata.txt"
        disponiveis_ficheiro: dict[str, int] = {}
        for linha in bvdata_tmp.read_text(encoding="utf-8").splitlines():
            campos = linha.split()
            if campos:
                disponiveis_ficheiro[campos[0]] = int(campos[1])
        exigir(
            all(
                disponiveis_ficheiro.get(empresa, -1)
                + sum(carteira.get(empresa, 0) for carteira in carteiras_finais)
                == 200
                for empresa in empresas
            ),
            "A lei de conservação falhou na persistência final: "
            f"bvdata={disponiveis_ficheiro}, carteiras={carteiras_finais}",
        )

    print(
        "T6: 20 investidores em 5 corretoras aceitaram 100 ordens; "
        "negócios secundários e conservação das 5 empresas verificados."
    )


def teste_t7() -> None:
    empresas = [f"Emp{i:03d}" for i in range(1, 101)]
    linhas = [f"{empresa} 500 10.00 10.00" for empresa in empresas]
    ids_corretoras = [f"T7B{i}" for i in range(1, 6)]
    sessoes: list[SessaoInvestidor] = []
    latencias_cotacoes_ms: list[list[float]] = [[] for _ in range(50)]
    latencias_ordens_ms: list[list[float]] = [[] for _ in range(50)]
    consultas_por_idx = [0] * 50
    ordens_por_idx = [0] * 50
    instantes_inicio = [0.0] * 50
    erros: list[str] = []

    with AmbienteBolsa("t7", prefixos_fifo=ids_corretoras) as ambiente:
        proc_srv = ambiente.iniciar_servidor(linhas_bvdata=linhas)
        processos_corretoras = [
            ambiente.iniciar_corretora(id_corretora)
            for id_corretora in ids_corretoras
        ]
        for indice in range(50):
            sessao = SessaoInvestidor(
                ambiente,
                f"T7B{indice // 10 + 1}",
                f"inv{indice % 10:02d}",
            )
            sessao.iniciar()
            sessoes.append(sessao)

        barreira_f1 = threading.Barrier(50)
        barreira_f2 = threading.Barrier(50)

        def submeter_ordem(
            indice: int,
            tipo: str,
            empresa: str,
            quantidade: int,
            preco: float,
        ) -> None:
            latencia, aceite, id_ordem, mensagem, _ = sessoes[indice].emitir_ordem(
                tipo, empresa, quantidade, preco
            )
            latencias_ordens_ms[indice].append(latencia)
            exigir(
                aceite and id_ordem is not None,
                f"Ordem {tipo} de {empresa} rejeitada para inv{indice}: "
                f"{mensagem}",
            )
            ordens_por_idx[indice] += 1

        def listar_100(indice: int) -> None:
            latencia, cotacoes, texto = sessoes[indice].listar_cotacoes()
            latencias_cotacoes_ms[indice].append(latencia)
            consultas_por_idx[indice] += 1
            exigir(
                len(cotacoes) == 100,
                f"inv{indice}: listar_cotacoes devolveu {len(cotacoes)} "
                f"empresas, esperadas 100.\n{texto}",
            )

        def executar_carga(indice: int) -> None:
            try:
                barreira_f1.wait(timeout=10.0)
                instantes_inicio[indice] = time.perf_counter()
                sessao = sessoes[indice]
                e1 = f"Emp{2 * indice + 1:03d}"
                e2 = f"Emp{2 * indice + 2:03d}"

                listar_100(indice)
                submeter_ordem(indice, "C", e1, 20, 11.00)
                submeter_ordem(indice, "C", e2, 20, 11.00)

                def compras_primarias_liquidadas() -> bool:
                    ativos = sessao.consultar_carteira()[1]
                    return (
                        ativos.get(e1, 0) >= 20
                        and ativos.get(e2, 0) >= 20
                    )

                _convergir(
                    f"compras primárias de inv{indice}",
                    compras_primarias_liquidadas,
                    timeout=15.0,
                )
                barreira_f2.wait(timeout=20.0)

                vizinho = (indice + 10) % 50
                v1 = f"Emp{2 * vizinho + 1:03d}"
                v2 = f"Emp{2 * vizinho + 2:03d}"
                submeter_ordem(indice, "V", e1, 3, 9.50)
                submeter_ordem(indice, "V", e2, 3, 9.50)
                listar_100(indice)
                submeter_ordem(indice, "C", v1, 3, 10.50)
                submeter_ordem(indice, "C", v2, 3, 10.50)
                submeter_ordem(indice, "V", e1, 3, 9.50)
                submeter_ordem(indice, "V", e2, 3, 9.50)
                listar_100(indice)
                submeter_ordem(indice, "C", v1, 3, 10.50)
                submeter_ordem(indice, "C", v2, 3, 10.50)
            except BaseException as erro:
                erros.append(f"inv{indice}: {erro}")

        threads = [
            threading.Thread(
                target=executar_carga,
                args=(indice,),
                name=f"T7-investidor-{indice}",
            )
            for indice in range(50)
        ]
        for thread in threads:
            thread.start()
        _juntar_threads(threads, timeout=60.0, descricao="carga concorrente T7")
        exigir(not erros, f"Falhas nas threads de T7: {erros}")
        inicio_benchmark = min(instantes_inicio)
        exigir(inicio_benchmark > 0, "A barreira F1 não registou o início.")
        duracao_submissao = time.perf_counter() - inicio_benchmark
        exigir(
            all(valor == 10 for valor in ordens_por_idx)
            and sum(ordens_por_idx) == 500,
            f"Esperadas 500 ordens aceites, obtidas {ordens_por_idx!r}.",
        )
        exigir(
            all(valor == 3 for valor in consultas_por_idx)
            and sum(consultas_por_idx) == 150,
            f"Esperadas 150 consultas válidas, obtidas {consultas_por_idx!r}.",
        )

        carteiras_finais: list[dict[str, int]] = []

        def convergencia_t7() -> bool:
            for sessao in sessoes:
                pendentes = sessao.consultar_ordens()[1]
                if any(ordem["tipo"] == "C" for ordem in pendentes):
                    return False
            carteiras = [
                sessao.consultar_carteira()[1] for sessao in sessoes
            ]
            cotacoes = sessoes[0].listar_cotacoes()[1]
            if len(cotacoes) != 100 or not all(
                empresa in cotacoes for empresa in empresas
            ):
                return False
            conservada = all(
                int(cotacoes[empresa]["disponiveis"])
                + sum(carteira.get(empresa, 0) for carteira in carteiras)
                == 500
                for empresa in empresas
            )
            if conservada:
                carteiras_finais.clear()
                carteiras_finais.extend(carteiras)
            return conservada

        _convergir(
            "matching e conservação das 100 empresas em T7",
            convergencia_t7,
            timeout=20.0,
        )
        duracao_total = time.perf_counter() - inicio_benchmark

        vmhwm_servidor = ler_vmhwm_kb(proc_srv.proc.pid)
        vmhwm_corretoras = [
            ler_vmhwm_kb(processo.proc.pid)
            for processo in processos_corretoras
        ]
        vmhwm_t7b1 = vmhwm_corretoras[0]
        vmhwm_max_corretoras = max(
            (valor for valor in vmhwm_corretoras if valor is not None),
            default=None,
        )

        for sessao in sessoes:
            sessao.terminar()
        for id_corretora in ids_corretoras:
            ambiente.parar_corretora(id_corretora)
        ambiente.parar_servidor_e_aguardar()

        log_servidor = _texto_log(ambiente, "eventos_servidor.txt")
        exigir(
            "inativada" not in log_servidor.casefold(),
            f"Uma corretora foi inativada durante T7.\n{log_servidor}",
        )
        linhas_negocios = [
            linha for linha in log_servidor.splitlines()
            if "Negócio:" in linha
        ]
        total_negocios = len(linhas_negocios)
        negocios_secundarios = sum(
            "vendedor=T7B" in linha for linha in linhas_negocios
        )
        exigir(
            negocios_secundarios > 0,
            "Não foram encontrados negócios secundários entre corretoras T7.",
        )

        bvdata_tmp = ambiente._exigir_tmpdir() / "bvdata.txt"
        linhas_persistidas = [
            linha.split()
            for linha in bvdata_tmp.read_text(encoding="utf-8").splitlines()
            if linha.strip()
        ]
        exigir(
            len(linhas_persistidas) == 100,
            f"Esperadas 100 linhas persistidas, obtidas {len(linhas_persistidas)}.",
        )
        disponiveis_ficheiro = {
            campos[0]: int(campos[1]) for campos in linhas_persistidas
        }
        exigir(
            all(
                disponiveis_ficheiro.get(empresa, -1)
                + sum(carteira.get(empresa, 0) for carteira in carteiras_finais)
                == 500
                for empresa in empresas
            ),
            "A lei de conservação falhou na persistência final de T7.",
        )

    latencias_cotacoes = [
        latencia
        for amostras in latencias_cotacoes_ms
        for latencia in amostras
    ]
    latencias_ordens = [
        latencia
        for amostras in latencias_ordens_ms
        for latencia in amostras
    ]
    exigir(
        len(latencias_cotacoes) == 150 and len(latencias_ordens) == 500,
        "Número de amostras de latência inesperado: "
        f"consultas={len(latencias_cotacoes)}, ordens={len(latencias_ordens)}.",
    )
    resumo_cotacoes = resumo_latencias(latencias_cotacoes)
    resumo_ordens = resumo_latencias(latencias_ordens)

    def memoria_formatada(valor: int | None) -> str:
        if valor is None:
            return "N/D"
        return f"{valor} KB ({valor / 1024:.2f} MB)"

    print("\n### Métricas experimentais — Cenário T7 (100 empresas)")
    print("| Métrica | Resultado |")
    print("|---|---:|")
    print(f"| Duração de submissão | {duracao_submissao:.3f} s |")
    print(f"| Duração total até convergência | {duracao_total:.3f} s |")
    print("| Total de consultas de cotações | 150 |")
    print("| Total de ordens aceites | 500 |")
    print(f"| Total de negócios liquidados | {total_negocios} |")
    print(f"| Negócios secundários inter-corretora | {negocios_secundarios} |")
    print(f"| Throughput de ordens (total) | {500 / duracao_total:.2f} ordens/s |")
    print(f"| Throughput de consultas (total) | {150 / duracao_total:.2f} consultas/s |")
    print(
        f"| Throughput de negócios (total) | "
        f"{total_negocios / duracao_total:.2f} negócios/s |"
    )
    print(f"| VmHWM do servidor | {memoria_formatada(vmhwm_servidor)} |")
    print(f"| VmHWM da corretora T7B1 | {memoria_formatada(vmhwm_t7b1)} |")
    print(
        f"| VmHWM máximo das 5 corretoras | "
        f"{memoria_formatada(vmhwm_max_corretoras)} |"
    )
    print("\n| Operação | média (ms) | p50 (ms) | p95 (ms) | p99 (ms) | máx (ms) |")
    print("|---|---:|---:|---:|---:|---:|")
    for nome, resumo in (
        ("MSG_LISTAR_COTACOES (100 empresas)", resumo_cotacoes),
        ("MSG_EMITIR_ORDEM", resumo_ordens),
    ):
        print(
            f"| {nome} | {resumo['media']:.2f} | {resumo['p50']:.2f} | "
            f"{resumo['p95']:.2f} | {resumo['p99']:.2f} | "
            f"{resumo['max']:.2f} |"
        )
    print(
        "T7: 100 empresas, 5 corretoras e 50 investidores concorrentes; "
        "500 ordens, consultas, matching, memória e conservação verificados."
    )


TESTES: dict[str, Callable[[], None]] = {
    "T1": teste_t1,
    "T2": teste_t2,
    "T3": teste_t3,
    "T4": teste_t4,
    "T5": teste_t5,
    "T6": teste_t6,
    "T7": teste_t7,
}


def _tratar_sinal(sinal_recebido: int, frame) -> None:
    raise KeyboardInterrupt(f"Recebido sinal {sinal.Signals(sinal_recebido).name}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Executa testes de integração isolados do Passo 7."
    )
    parser.add_argument(
        "testes",
        nargs="*",
        help="IDs dos testes a executar (por omissão, todos).",
    )
    args = parser.parse_args(argv)
    desconhecidos = [nome for nome in args.testes if nome not in TESTES]
    if desconhecidos:
        parser.error(
            f"testes desconhecidos: {', '.join(desconhecidos)} "
            f"(válidos: {', '.join(TESTES)})"
        )

    try:
        verificar_prerequisitos()
    except (FalhaTeste, OSError) as erro:
        print(f"ERRO de pré-verificação: {erro}", file=sys.stderr)
        return 1

    selecionados = args.testes or list(TESTES)
    resultados: list[tuple[str, bool, float, str]] = []
    for nome in selecionados:
        inicio = time.perf_counter()
        try:
            TESTES[nome]()
        except KeyboardInterrupt:
            raise
        except BaseException as erro:
            resultados.append(
                (nome, False, time.perf_counter() - inicio, str(erro))
            )
            print(f"{nome}: FAIL — {erro}", file=sys.stderr)
        else:
            resultados.append(
                (nome, True, time.perf_counter() - inicio, "")
            )

    print("\nResumo dos testes:")
    for nome, passou, duracao, detalhe in resultados:
        estado = "PASS" if passou else "FAIL"
        linha = f"{nome}: {estado} ({duracao:.2f}s)"
        if detalhe:
            linha += f" — {detalhe}"
        print(linha)
    return 0 if all(item[1] for item in resultados) else 1


if __name__ == "__main__":
    anteriores = {
        sig: signal.getsignal(sig)
        for sig in (signal.SIGINT, signal.SIGTERM)
    }
    signal.signal(signal.SIGINT, _tratar_sinal)
    signal.signal(signal.SIGTERM, _tratar_sinal)
    try:
        raise SystemExit(main())
    except KeyboardInterrupt as erro:
        for ambiente in list(AmbienteBolsa._ativos):
            ambiente.limpar()
        print(f"Interrompido: {erro}", file=sys.stderr)
        raise SystemExit(130)
    finally:
        for sig, handler in anteriores.items():
            signal.signal(sig, handler)
