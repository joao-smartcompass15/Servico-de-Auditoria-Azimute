package dominio

import "testing"

func TestRegraExecucao_Casa(t *testing.T) {
	m := mensagemValida()
	m.Acao = "lote.editado"
	m.Entidade = "lote"
	m.TipoUsuario = "prefeitura"
	m.MunicipioID = "mun-a"

	casos := []struct {
		nome  string
		regra RegraExecucao
		quer  bool
	}{
		{"nome exato", RegraExecucao{Acao: "lote.editado"}, true},
		{"outro nome", RegraExecucao{Acao: "lote.criado"}, false},
		{"curinga no fim", RegraExecucao{Acao: "lote.*"}, true},
		{"curinga não casa prefixo parecido", RegraExecucao{Acao: "lo.*"}, false},
		{"todas", RegraExecucao{Acao: "*"}, true},
		{"campos extras batem", RegraExecucao{Acao: "lote.*", TipoUsuario: "prefeitura", MunicipioID: "mun-a"}, true},
		{"um campo extra não bate", RegraExecucao{Acao: "lote.*", MunicipioID: "mun-b"}, false},
		{"entidade não bate", RegraExecucao{Acao: "*", Entidade: "cda"}, false},
	}
	for _, c := range casos {
		t.Run(c.nome, func(t *testing.T) {
			if got := c.regra.Casa(m); got != c.quer {
				t.Fatalf("Casa = %v, queria %v", got, c.quer)
			}
		})
	}
}

func TestRegraExecucao_Validar(t *testing.T) {
	casos := []struct {
		acao     string
		querErro bool
	}{
		{"lote.editado", false},
		{"lote.*", false},
		{"*", false},
		{"", true},
		{" lote.editado", true},
		{"*.editado", true},
		{"lote*", true},
		{"lote.*.x", true},
	}
	for _, c := range casos {
		t.Run(c.acao, func(t *testing.T) {
			if err := (RegraExecucao{Acao: c.acao}).Validar(); (err != nil) != c.querErro {
				t.Fatalf("erro = %v, queria erro? %v", err, c.querErro)
			}
		})
	}
}

func TestRegrasExecucao_PrimeiraQueCasa(t *testing.T) {
	m := mensagemValida()
	m.Acao = "solicitacao.aprovada"

	regras := RegrasExecucao{{Acao: "lote.*"}, {Acao: "solicitacao.*"}, {Acao: "*"}}
	regra, casou := regras.Casa(m)
	if !casou || regra.Acao != "solicitacao.*" {
		t.Fatalf("casou=%v regra=%q, queria a regra solicitacao.*", casou, regra.Acao)
	}

	if _, casou := (RegrasExecucao{}).Casa(m); casou {
		t.Fatal("lista vazia não deveria casar nada")
	}
}
