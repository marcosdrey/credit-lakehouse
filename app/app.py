"""Consulta de carteira: customer lookup and portfolio indicators, read from Lakebase.

Routes: ``/`` (page), ``/api/indicadores``, ``/api/clientes/<id>`` and ``/health``
(process only, does not wake the database up).
"""

from __future__ import annotations

import logging
import os

from consultas import Lakebase, cliente_id_valido, para_json
from flask import Flask, jsonify, render_template, request
from werkzeug.exceptions import HTTPException

INDISPONIVEL = "O banco não respondeu. Ele pode estar acordando: tente de novo em 30 segundos."


def reais(valor) -> str:
    """1234567.8 -> R$ 1.234.567,80"""
    return "R$ " + f"{valor or 0:,.2f}".translate(str.maketrans(",.", ".,"))


def percentual(valor) -> str:
    return f"{valor or 0:.2f}%".replace(".", ",")


def create_app(fonte=None) -> Flask:
    app = Flask(__name__)
    app.jinja_env.filters.update(reais=reais, percentual=percentual)
    if fonte is None:
        fonte = Lakebase(os.environ["LAKEBASE_ENDPOINT"], os.environ["APP_SCHEMA"])

    @app.get("/")
    def pagina():
        texto = request.args.get("cliente_id")
        contexto = {"busca": texto or "", "indicadores": None, "cliente": None, "aviso": None}
        status = 200
        try:
            contexto["indicadores"] = fonte.indicadores()
            if texto:
                numero = cliente_id_valido(texto)
                if numero is None:
                    contexto["aviso"] = "Digite um ID de cliente válido, só com números."
                else:
                    contexto["cliente"] = fonte.cliente(numero)
                    if contexto["cliente"] is None:
                        contexto["aviso"] = f"Nenhum cliente com o ID {numero}."
        except Exception:
            logging.exception("Lakebase query failed")
            contexto["aviso"], status = INDISPONIVEL, 503
        return render_template("index.html", **contexto), status

    @app.get("/api/indicadores")
    def api_indicadores():
        return jsonify(para_json(fonte.indicadores()))

    @app.get("/api/clientes/<texto>")
    def api_cliente(texto: str):
        numero = cliente_id_valido(texto)
        if numero is None:
            return jsonify(erro="ID inválido"), 400
        linha = fonte.cliente(numero)
        if linha is None:
            return jsonify(erro="cliente não encontrado"), 404
        return jsonify(para_json(linha))

    @app.errorhandler(Exception)
    def falha(erro):
        if isinstance(erro, HTTPException):
            return erro
        logging.exception("request failed")
        return jsonify(erro=INDISPONIVEL), 503

    @app.get("/health")
    def health():
        return jsonify(status="ok")

    return app
