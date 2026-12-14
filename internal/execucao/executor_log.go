// Package execucao executa as ações escolhidas pelos filtros.
//
// TEMPORÁRIO: por enquanto só escreve no log. Quando estiver definido o que
// cada ação dispara (e quem aprova), o executor real entra aqui com o mesmo
// método Executar, e o main.go troca uma linha.
package execucao

import (
	"context"
	"log/slog"

	"api-auditoria/internal/dominio"
	"api-auditoria/internal/service"
)

var _ service.Executor = (*ExecutorEmLog)(nil)

type ExecutorEmLog struct {
	log *slog.Logger
}

func NovoExecutorEmLog(log *slog.Logger) *ExecutorEmLog {
	return &ExecutorEmLog{log: log}
}

func (e *ExecutorEmLog) Executar(ctx context.Context, m dominio.Mensagem) error {
	// Só identificadores: motivo e dados podem trazer informação pessoal.
	e.log.InfoContext(ctx, "ação selecionada para execução (temporário: só log)",
		"id", m.ID, "acao", m.Acao, "entidade", m.Entidade, "entidade_id", m.EntidadeID,
		"municipio_id", m.MunicipioID, "tipo_usuario", m.TipoUsuario)
	return nil
}
