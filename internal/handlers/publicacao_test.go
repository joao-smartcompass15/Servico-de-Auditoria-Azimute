package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"api-auditoria/internal/dominio"
)

// publicacaoFake imita o service: valida como o de verdade e pode simular o Kafka fora.
type publicacaoFake struct {
	recebidas []dominio.Mensagem
	falha     error
}

func (f *publicacaoFake) Publicar(_ context.Context, m dominio.Mensagem) (dominio.Mensagem, error) {
	if m.ID == "" {
		m.ID = "gerado-1"
	}
	if err := m.Validar(); err != nil {
		return m, err
	}
	if f.falha != nil {
		return m, fmt.Errorf("publicar %s: %w", m.ID, f.falha)
	}
	f.recebidas = append(f.recebidas, m)
	return m, nil
}

const corpoValido = `{
  "id": "a-1", "acao": "solicitacao.criada", "entidade": "solicitacao", "entidade_id": "S-1",
  "usuario_id": "u-1", "ocorrido_em": "2026-11-30T10:00:00Z", "dados": {"campos": ["texto"]}
}`

func publicar(t *testing.T, api http.Handler, corpo, autorizacao string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/acoes", strings.NewReader(corpo))
	if autorizacao != "" {
		req.Header.Set("Authorization", autorizacao)
	}
	resp := httptest.NewRecorder()
	api.ServeHTTP(resp, req)
	return resp
}

func TestPublicar_Status(t *testing.T) {
	const autorizado = "Bearer " + tokenDeTeste

	casos := []struct {
		nome        string
		corpo       string
		autorizacao string
		falhaKafka  error
		queroStatus int
		queroNoTopo int
	}{
		{"publica", corpoValido, autorizado, nil, http.StatusAccepted, 1},
		{"sem token", corpoValido, "", nil, http.StatusUnauthorized, 0},
		{"token errado", corpoValido, "Bearer token-errado-com-mais-de-32-caracteres-999", nil, http.StatusUnauthorized, 0},
		{"não é JSON", `{isto não é json`, autorizado, nil, http.StatusBadRequest, 0},
		{"campo desconhecido", `{"acao": "x", "usuarioId": "u-1"}`, autorizado, nil, http.StatusBadRequest, 0},
		{"duas mensagens no corpo", corpoValido + corpoValido, autorizado, nil, http.StatusBadRequest, 0},
		{"fora do contrato (sem usuario_id)", `{"acao": "solicitacao.criada", "entidade": "solicitacao", "entidade_id": "S-1", "ocorrido_em": "2026-11-30T10:00:00Z"}`,
			autorizado, nil, http.StatusBadRequest, 0},
		{"kafka fora", corpoValido, autorizado, errors.New("sem líder"), http.StatusServiceUnavailable, 0},
		{"corpo grande demais", `{"dados": {"x": "` + strings.Repeat("a", tamanhoMaximoCorpo) + `"}}`, autorizado, nil,
			http.StatusRequestEntityTooLarge, 0},
	}

	for _, c := range casos {
		t.Run(c.nome, func(t *testing.T) {
			servico := &publicacaoFake{falha: c.falhaKafka}
			resp := publicar(t, NovaAPIPublicacao(servico, tokenDeTeste, logMudo), c.corpo, c.autorizacao)

			if resp.Code != c.queroStatus {
				t.Fatalf("status = %d, queria %d (corpo: %s)", resp.Code, c.queroStatus, resp.Body.String())
			}
			if len(servico.recebidas) != c.queroNoTopo {
				t.Fatalf("publicadas = %d, queria %d", len(servico.recebidas), c.queroNoTopo)
			}
		})
	}
}

func TestPublicar_DevolveOID(t *testing.T) {
	semID := strings.Replace(corpoValido, `"id": "a-1", `, "", 1)
	resp := publicar(t, NovaAPIPublicacao(&publicacaoFake{}, tokenDeTeste, logMudo), semID, "Bearer "+tokenDeTeste)
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d (corpo: %s)", resp.Code, resp.Body.String())
	}

	var corpo map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&corpo); err != nil {
		t.Fatal(err)
	}
	if corpo["id"] != "gerado-1" {
		t.Fatalf("id = %q, queria o gerado pelo service", corpo["id"])
	}
}

// Só a rota de publicação: a de consulta não existe neste servidor.
func TestPublicar_ServidorNaoExpoeConsulta(t *testing.T) {
	api := NovaAPIPublicacao(&publicacaoFake{}, tokenDeTeste, logMudo)
	if status := chamar(t, api, "/api/v1/auditoria?escopo=plataforma", "Bearer "+tokenDeTeste); status != http.StatusNotFound {
		t.Fatalf("status = %d, queria 404", status)
	}
}
