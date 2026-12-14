package dominio

import (
	"errors"
	"fmt"
	"strings"
)

// RegraExecucao diz quais mensagens do tópico o EXECUTOR deve pegar.
//
// O tópico é um só (azimute.mensagens) e todos os consumidores leem tudo: a
// auditoria registra cada mensagem, e o executor usa estas regras para
// escolher o que executar. Campo vazio = aceita qualquer valor; os campos
// preenchidos precisam bater TODOS (E lógico).
type RegraExecucao struct {
	// Acao é obrigatória: o nome exato ("lote.editado"), um prefixo com
	// curinga no fim ("lote.*") ou "*" para todas.
	Acao        string `json:"acao"`
	Entidade    string `json:"entidade,omitempty"`
	TipoUsuario string `json:"tipo_usuario,omitempty"`
	MunicipioID string `json:"municipio_id,omitempty"`
}

// Validar recusa regra que nunca casaria do jeito que quem escreveu esperava.
func (r RegraExecucao) Validar() error {
	switch {
	case strings.TrimSpace(r.Acao) == "":
		return errors.New("acao obrigatória (use \"*\" para todas)")
	case strings.TrimSpace(r.Acao) != r.Acao:
		return fmt.Errorf("acao %q tem espaço no início ou no fim", r.Acao)
	case r.Acao == "*":
		return nil
	case strings.Contains(strings.TrimSuffix(r.Acao, ".*"), "*"):
		return fmt.Errorf("acao %q: o curinga só vale sozinho (\"*\") ou no fim (\"lote.*\")", r.Acao)
	}
	return nil
}

// Casa diz se a mensagem atende à regra.
func (r RegraExecucao) Casa(m Mensagem) bool {
	return casaAcao(r.Acao, m.Acao) &&
		casaCampo(r.Entidade, m.Entidade) &&
		casaCampo(r.TipoUsuario, m.TipoUsuario) &&
		casaCampo(r.MunicipioID, m.MunicipioID)
}

func casaAcao(padrao, acao string) bool {
	if padrao == "*" {
		return true
	}
	// "lote.*" vira o prefixo "lote.": casa "lote.criado", não casa "loteamento.criado".
	if prefixo, temCuringa := strings.CutSuffix(padrao, "*"); temCuringa {
		return strings.HasPrefix(acao, prefixo)
	}
	return padrao == acao
}

func casaCampo(esperado, valor string) bool {
	return esperado == "" || esperado == valor
}

// RegrasExecucao é a lista do arquivo de filtros. Basta UMA regra casar (OU
// lógico entre as regras). Lista vazia não executa nada.
type RegrasExecucao []RegraExecucao

// Casa devolve a primeira regra que atende à mensagem (útil para o log dizer
// POR QUE a mensagem foi escolhida) e se alguma atendeu.
func (rs RegrasExecucao) Casa(m Mensagem) (RegraExecucao, bool) {
	for _, r := range rs {
		if r.Casa(m) {
			return r, true
		}
	}
	return RegraExecucao{}, false
}
