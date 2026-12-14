package service

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"api-auditoria/internal/dominio"
)

// PublicadorEventos é a porta que coloca uma mensagem no tópico.
type PublicadorEventos interface {
	Publicar(ctx context.Context, m dominio.Mensagem) error
}

// Publicacao é o GATILHO: recebe uma ação (pela API) e a coloca no tópico
// azimute.mensagens. Dali em diante ela segue o caminho de qualquer outra
// mensagem: a auditoria registra e o executor decide se executa.
type Publicacao struct {
	publicador PublicadorEventos
}

func NovaPublicacao(publicador PublicadorEventos) *Publicacao {
	return &Publicacao{publicador: publicador}
}

// Publicar completa o que pode ser completado, valida e publica. Devolve a
// mensagem como foi publicada (com o id gerado, se não veio).
//
//   - id ausente: gera um UUID. Quem chama e quer poder reenviar sem duplicar
//     deve mandar o próprio id (a auditoria grava pelo id).
//   - ocorrido_em ausente: usa o momento do recebimento.
//
// Ação fora do catálogo NÃO é recusada: o tópico registra tudo, e a auditoria
// marca o registro com o alerta acao_fora_do_catalogo.
func (p *Publicacao) Publicar(ctx context.Context, m dominio.Mensagem) (dominio.Mensagem, error) {
	if m.ID == "" {
		m.ID = novoUUID()
	}
	if m.OcorridoEm.IsZero() {
		m.OcorridoEm = time.Now().UTC()
	}
	if err := m.Validar(); err != nil {
		return m, err
	}
	if err := p.publicador.Publicar(ctx, m); err != nil {
		return m, fmt.Errorf("publicar %s: %w", m.ID, err)
	}
	return m, nil
}

// novoUUID gera um UUID versão 4 (aleatório), o mesmo formato dos ids da plataforma.
func novoUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])      // crypto/rand.Read não falha (desde o Go 1.24)
	b[6] = (b[6] & 0x0f) | 0x40 // versão 4
	b[8] = (b[8] & 0x3f) | 0x80 // variante RFC 4122
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
