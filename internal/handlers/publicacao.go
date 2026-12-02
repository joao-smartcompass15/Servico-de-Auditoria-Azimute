// API INTERNA de publicação: o GATILHO que coloca ações no tópico.
//
// POST /api/v1/acoes recebe uma mensagem no contrato v2 e a publica em
// azimute.mensagens. Dali ela segue como qualquer outra: a auditoria registra
// e o executor decide, pelos filtros, se executa.
//
// Roda num servidor e numa porta separados da API de consulta, com token
// próprio (AUDITORIA_TOKEN_PUBLICACAO): quem publica não consulta e quem
// consulta não publica. Também não depende do Mongo nem do Cassandra; só do
// Kafka. Como a consulta, não entra no Kong.
package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"api-auditoria/internal/dominio"
)

// ServicoPublicacao é o que a API precisa do service.
type ServicoPublicacao interface {
	Publicar(ctx context.Context, m dominio.Mensagem) (dominio.Mensagem, error)
}

// tamanhoMaximoCorpo: uma mensagem leva nomes de campo, não valores; 64 KiB
// sobra. Acima disso responde 413 sem ler o resto.
const tamanhoMaximoCorpo = 64 << 10

// prazoPublicacao: quanto a requisição espera o Kafka confirmar. Abaixo do
// WriteTimeout do servidor (15 s), para dar tempo de responder 503.
const prazoPublicacao = 10 * time.Second

type apiPublicacao struct {
	publicacao ServicoPublicacao
	log        *slog.Logger
}

func NovaAPIPublicacao(publicacao ServicoPublicacao, tokenPublicacao string, log *slog.Logger) http.Handler {
	api := &apiPublicacao{publicacao: publicacao, log: log}
	protegida := exigirTokenDeServico(tokenPublicacao, log)

	rotas := http.NewServeMux()
	rotas.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		responderJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	rotas.Handle("POST /api/v1/acoes", protegida(api.publicar))
	return rotas
}

// publicar: POST /api/v1/acoes
//
//	202: publicada; o corpo traz o id (gerado, se não veio)
//	400: JSON inválido, campo desconhecido ou mensagem fora do contrato
//	401: sem o token de publicação
//	413: corpo grande demais
//	503: o Kafka não confirmou; quem chamou deve tentar de novo (com o mesmo id)
func (a *apiPublicacao) publicar(w http.ResponseWriter, r *http.Request) {
	corpo, err := io.ReadAll(http.MaxBytesReader(w, r.Body, tamanhoMaximoCorpo))
	if err != nil {
		var grandeDemais *http.MaxBytesError
		if errors.As(err, &grandeDemais) {
			responderErro(w, http.StatusRequestEntityTooLarge, "corpo maior que 64 KiB")
			return
		}
		responderErro(w, http.StatusBadRequest, "não foi possível ler o corpo")
		return
	}

	m, err := lerMensagem(corpo)
	if err != nil {
		responderErro(w, http.StatusBadRequest, err.Error())
		return
	}

	ctx, cancelar := context.WithTimeout(r.Context(), prazoPublicacao)
	defer cancelar()

	publicada, err := a.publicacao.Publicar(ctx, m)
	switch {
	case errors.Is(err, dominio.ErrMensagemInvalida):
		responderErro(w, http.StatusBadRequest, err.Error())
		return
	case err != nil:
		a.log.ErrorContext(r.Context(), "falha ao publicar no kafka", "id", publicada.ID, "acao", publicada.Acao, "erro", err)
		responderErro(w, http.StatusServiceUnavailable, "fila indisponível; tente de novo com o mesmo id")
		return
	}

	a.log.InfoContext(r.Context(), "ação publicada no tópico",
		"id", publicada.ID, "acao", publicada.Acao, "entidade", publicada.Entidade, "entidade_id", publicada.EntidadeID)
	responderJSON(w, http.StatusAccepted, map[string]string{"id": publicada.ID, "status": "publicada"})
}

// lerMensagem converte o corpo, com o mesmo rigor do catálogo: campo
// desconhecido é erro (um "usuarioId" no lugar de "usuario_id" não pode virar
// mensagem sem usuário em silêncio). Aceita o BOM que o PowerShell às vezes põe.
func lerMensagem(corpo []byte) (dominio.Mensagem, error) {
	decodificador := json.NewDecoder(bytes.NewReader(bytes.TrimPrefix(corpo, bomUTF8)))
	decodificador.DisallowUnknownFields()

	var m dominio.Mensagem
	if err := decodificador.Decode(&m); err != nil {
		return m, errors.New("JSON inválido: " + err.Error())
	}
	if decodificador.More() {
		return m, errors.New("JSON inválido: envie uma mensagem por requisição")
	}
	return m, nil
}
