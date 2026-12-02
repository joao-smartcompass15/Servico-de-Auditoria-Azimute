package service

import (
	"context"
	"fmt"

	"api-auditoria/internal/dominio"
)

// Executor é a porta que EXECUTA uma ação escolhida pelos filtros.
type Executor interface {
	Executar(ctx context.Context, m dominio.Mensagem) error
}

// ProcessadorExecucao é o segundo consumidor do tópico. A auditoria lê tudo e
// registra; este lê o MESMO tópico, com outro consumer group, e só passa
// adiante o que casa com os filtros. Não depende de banco nenhum: com
// Cassandra ou Mongo fora, ele segue lendo.
//
// Tem o mesmo método Processar do Processador da auditoria, então reaproveita
// o consumidor Kafka (insistência, confirmação em lote) sem mudar nada lá.
type ProcessadorExecucao struct {
	regras   dominio.RegrasExecucao
	executor Executor
}

func NovoProcessadorExecucao(regras dominio.RegrasExecucao, executor Executor) *ProcessadorExecucao {
	return &ProcessadorExecucao{regras: regras, executor: executor}
}

// Processar executa a mensagem se algum filtro casar; caso contrário, ignora.
// Mensagem inválida devolve dominio.ErrMensagemInvalida (o consumidor descarta
// e registra no log; a auditoria também a registra no log dela).
func (p *ProcessadorExecucao) Processar(ctx context.Context, m dominio.Mensagem) error {
	if err := m.Validar(); err != nil {
		return err
	}
	if _, casou := p.regras.Casa(m); !casou {
		return nil
	}
	// Entrega "pelo menos uma vez": numa queda, a mesma mensagem pode chegar de
	// novo. O executor real deve usar m.ID para não executar duas vezes.
	if err := p.executor.Executar(ctx, m); err != nil {
		return fmt.Errorf("executar %s: %w", m.ID, err)
	}
	return nil
}
