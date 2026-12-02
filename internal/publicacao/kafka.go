// Package publicacao coloca mensagens no tópico do Kafka.
package publicacao

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"

	"api-auditoria/internal/dominio"
	"api-auditoria/internal/service"
)

var _ service.PublicadorEventos = (*PublicadorKafka)(nil)

type PublicadorKafka struct {
	escritor *kafka.Writer
}

// NovoPublicadorKafka usa as mesmas garantias do cmd/carga:
//   - chave <entidade>:<entidade_id> com balanceamento por hash: a mesma
//     entidade cai sempre na mesma partição, e a ordem por entidade se mantém;
//   - RequireAll: só responde "publicado" depois que as réplicas confirmaram,
//     então a queda de um broker logo depois não perde a mensagem.
func NovoPublicadorKafka(brokers []string, topico string) *PublicadorKafka {
	return &PublicadorKafka{escritor: &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topico,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		// O padrão (1 s) seria o tempo mínimo de cada chamada HTTP: a escrita é
		// síncrona e o escritor espera o lote encher ou o prazo vencer.
		BatchTimeout:    10 * time.Millisecond,
		MaxAttempts:     5, // aguenta a troca de líder quando um broker cai
		WriteBackoffMin: 100 * time.Millisecond,
		WriteBackoffMax: time.Second,
		// O tópico é criado de propósito (kafka-init no local, à mão no Dokploy).
		// Um nome errado deve falhar, não criar um tópico novo em silêncio.
		AllowAutoTopicCreation: false,
	}}
}

func (p *PublicadorKafka) Publicar(ctx context.Context, m dominio.Mensagem) error {
	valor, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("converter mensagem %s: %w", m.ID, err)
	}
	return p.escritor.WriteMessages(ctx, kafka.Message{
		Key:   []byte(m.Entidade + ":" + m.EntidadeID),
		Value: valor,
	})
}

// Close envia o que estiver pendente e fecha as conexões.
func (p *PublicadorKafka) Close() error {
	return p.escritor.Close()
}
