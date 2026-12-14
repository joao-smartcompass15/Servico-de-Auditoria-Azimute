package config

import (
	"strings"
	"testing"
)

func TestLerFiltros(t *testing.T) {
	casos := []struct {
		nome       string
		conteudo   string
		querRegras int
		querErro   bool
	}{
		{"válido", `{"regras": [{"acao": "solicitacao.*"}, {"acao": "lote.editado", "tipo_usuario": "prefeitura"}]}`, 2, false},
		{"lista vazia é permitida", `{"regras": []}`, 0, false},
		{"campo da regra com erro de digitação", `{"regras": [{"acao": "lote.*", "municipio": "x"}]}`, 0, true},
		{"chave raiz com erro de digitação", `{"regra": [{"acao": "lote.*"}]}`, 0, true},
		{"regra sem ação", `{"regras": [{"entidade": "lote"}]}`, 0, true},
		{"curinga no meio", `{"regras": [{"acao": "*.editado"}]}`, 0, true},
		{"não é JSON", `isto não é json`, 0, true},
	}

	for _, c := range casos {
		t.Run(c.nome, func(t *testing.T) {
			regras, err := lerFiltros(strings.NewReader(c.conteudo), "teste")
			if (err != nil) != c.querErro {
				t.Fatalf("erro = %v, queria erro? %v", err, c.querErro)
			}
			if err == nil && len(regras) != c.querRegras {
				t.Fatalf("regras = %d, queria %d", len(regras), c.querRegras)
			}
		})
	}
}

// O arquivo real do projeto também precisa ser válido.
func TestFiltrosDoProjetoSaoValidos(t *testing.T) {
	if _, err := CarregarFiltros("../../config/filtros.json"); err != nil {
		t.Fatal(err)
	}
}
