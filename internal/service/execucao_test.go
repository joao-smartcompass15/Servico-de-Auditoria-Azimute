package service_test

import (
	"context"
	"errors"
	"testing"

	"api-auditoria/internal/dominio"
	"api-auditoria/internal/service"
)

type executorFake struct {
	executadas []dominio.Mensagem
	falha      error
}

func (f *executorFake) Executar(_ context.Context, m dominio.Mensagem) error {
	if f.falha != nil {
		return f.falha
	}
	f.executadas = append(f.executadas, m)
	return nil
}

var regrasTeste = dominio.RegrasExecucao{
	{Acao: "solicitacao.aprovada"},
	{Acao: "lote.*", TipoUsuario: "prefeitura"},
}

func TestProcessarExecucao(t *testing.T) {
	loteDaPlataforma := mensagem("lote.editado", "")
	loteDaPlataforma.Entidade = "lote"
	loteDaPlataforma.TipoUsuario = "plataforma"

	loteDaPrefeitura := loteDaPlataforma
	loteDaPrefeitura.TipoUsuario = "prefeitura"

	semUsuario := mensagem("solicitacao.aprovada", "")
	semUsuario.UsuarioID = ""

	casos := []struct {
		nome          string
		msg           dominio.Mensagem
		querErro      error
		querExecutada bool
	}{
		{"casa pelo nome: executa", mensagem("solicitacao.aprovada", ""), nil, true},
		{"não casa: ignora sem erro", mensagem("solicitacao.criada", ""), nil, false},
		{"casa a ação mas não o tipo de usuário: ignora", loteDaPlataforma, nil, false},
		{"casa curinga e tipo de usuário: executa", loteDaPrefeitura, nil, true},
		{"inválida: rejeitada", semUsuario, dominio.ErrMensagemInvalida, false},
	}

	for _, c := range casos {
		t.Run(c.nome, func(t *testing.T) {
			executor := &executorFake{}
			err := service.NovoProcessadorExecucao(regrasTeste, executor).Processar(context.Background(), c.msg)

			if !errors.Is(err, c.querErro) {
				t.Fatalf("erro = %v, queria %v", err, c.querErro)
			}
			if executou := len(executor.executadas) == 1; executou != c.querExecutada {
				t.Fatalf("executou = %v, queria %v", executou, c.querExecutada)
			}
		})
	}
}

// Falha do executor volta como erro: o consumidor tenta a MESMA mensagem de novo.
func TestProcessarExecucao_FalhaNoExecutor(t *testing.T) {
	falha := errors.New("destino fora do ar")
	executor := &executorFake{falha: falha}

	err := service.NovoProcessadorExecucao(regrasTeste, executor).
		Processar(context.Background(), mensagem("solicitacao.aprovada", ""))
	if !errors.Is(err, falha) {
		t.Fatalf("erro = %v, queria %v", err, falha)
	}
}
