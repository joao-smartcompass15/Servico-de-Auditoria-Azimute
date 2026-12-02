package service_test

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"api-auditoria/internal/dominio"
	"api-auditoria/internal/service"
)

type publicadorFake struct {
	publicadas []dominio.Mensagem
	falha      error
}

func (f *publicadorFake) Publicar(_ context.Context, m dominio.Mensagem) error {
	if f.falha != nil {
		return f.falha
	}
	f.publicadas = append(f.publicadas, m)
	return nil
}

var formatoUUIDv4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestPublicar_GeraIDQuandoAusente(t *testing.T) {
	publicador := &publicadorFake{}
	m := mensagem("solicitacao.criada", "")
	m.ID = ""
	quando := m.OcorridoEm

	publicada, err := service.NovaPublicacao(publicador).Publicar(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	if !formatoUUIDv4.MatchString(publicada.ID) {
		t.Fatalf("id gerado %q não é um UUID v4", publicada.ID)
	}
	if !publicada.OcorridoEm.Equal(quando) {
		t.Fatalf("ocorrido_em informado foi trocado: %v", publicada.OcorridoEm)
	}
	if len(publicador.publicadas) != 1 || publicador.publicadas[0].ID != publicada.ID {
		t.Fatalf("publicadas = %+v", publicador.publicadas)
	}
}

func TestPublicar_UsaAgoraQuandoSemData(t *testing.T) {
	m := mensagem("solicitacao.criada", "")
	m.OcorridoEm = time.Time{}

	antes := time.Now().UTC()
	publicada, err := service.NovaPublicacao(&publicadorFake{}).Publicar(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	if publicada.OcorridoEm.Before(antes) {
		t.Fatalf("ocorrido_em = %v, queria o momento do recebimento (>= %v)", publicada.OcorridoEm, antes)
	}
}

func TestPublicar_MantemIDInformado(t *testing.T) {
	publicador := &publicadorFake{}
	publicada, err := service.NovaPublicacao(publicador).Publicar(context.Background(), mensagem("solicitacao.criada", ""))
	if err != nil {
		t.Fatal(err)
	}
	if publicada.ID != "msg-1" {
		t.Fatalf("id = %q, queria o informado (msg-1)", publicada.ID)
	}
}

// Fora do catálogo também vai para o tópico: lá tudo é registrado.
func TestPublicar_AceitaAcaoForaDoCatalogo(t *testing.T) {
	publicador := &publicadorFake{}
	if _, err := service.NovaPublicacao(publicador).Publicar(context.Background(), mensagem("algo.novo", "")); err != nil {
		t.Fatal(err)
	}
	if len(publicador.publicadas) != 1 {
		t.Fatal("ação fora do catálogo deveria ser publicada")
	}
}

func TestPublicar_InvalidaNaoChegaAoTopico(t *testing.T) {
	publicador := &publicadorFake{}
	m := mensagem("solicitacao.criada", "")
	m.UsuarioID = ""

	_, err := service.NovaPublicacao(publicador).Publicar(context.Background(), m)
	if !errors.Is(err, dominio.ErrMensagemInvalida) {
		t.Fatalf("erro = %v, queria ErrMensagemInvalida", err)
	}
	if len(publicador.publicadas) != 0 {
		t.Fatal("mensagem inválida não pode ser publicada")
	}
}

func TestPublicar_FalhaNoKafka(t *testing.T) {
	falha := errors.New("kafka fora")
	_, err := service.NovaPublicacao(&publicadorFake{falha: falha}).
		Publicar(context.Background(), mensagem("solicitacao.criada", ""))
	if !errors.Is(err, falha) {
		t.Fatalf("erro = %v, queria %v", err, falha)
	}
	if errors.Is(err, dominio.ErrMensagemInvalida) {
		t.Fatal("falha do Kafka não pode parecer mensagem inválida (a API responderia 400 em vez de 503)")
	}
}
