package config

import (
	"strings"
	"testing"
)

func TestValidar_TokenDeServico(t *testing.T) {
	base := Config{KafkaBrokers: []string{"localhost:9092"}, KafkaConsumidores: 3}

	casos := []struct {
		nome     string
		token    string
		querErro bool
	}{
		{"sem token", "", true},
		{"token curto", strings.Repeat("a", TamanhoMinimoToken-1), true},
		{"token no mínimo", strings.Repeat("a", TamanhoMinimoToken), false},
	}

	for _, c := range casos {
		t.Run(c.nome, func(t *testing.T) {
			cfg := base
			cfg.TokenServico = c.token
			if err := cfg.Validar(); (err != nil) != c.querErro {
				t.Fatalf("erro = %v, queria erro? %v", err, c.querErro)
			}
		})
	}
}

func TestKafkaConsumidores(t *testing.T) {
	token := strings.Repeat("a", TamanhoMinimoToken)

	t.Setenv("KAFKA_CONSUMIDORES", "")
	if n := Carregar().KafkaConsumidores; n != 3 {
		t.Fatalf("padrão = %d, queria 3 (as partições do tópico local)", n)
	}

	casos := []struct {
		valor    string
		querErro bool
	}{
		{"1", false},
		{"32", false},
		{"0", true},
		{"33", true},
		{"três", true}, // não é número: vira -1 e o Validar recusa
	}
	for _, c := range casos {
		t.Run(c.valor, func(t *testing.T) {
			t.Setenv("KAFKA_CONSUMIDORES", c.valor)
			cfg := Carregar()
			cfg.TokenServico = token
			if err := cfg.Validar(); (err != nil) != c.querErro {
				t.Fatalf("erro = %v, queria erro? %v", err, c.querErro)
			}
		})
	}
}

func TestCarregar_TokenNaoTemPadrao(t *testing.T) {
	t.Setenv("AUDITORIA_TOKEN_SERVICO", "")
	t.Setenv("AUDITORIA_TOKEN_PUBLICACAO", "")
	cfg := Carregar()
	if cfg.TokenServico != "" || cfg.TokenPublicacao != "" {
		t.Fatal("os tokens não podem ter valor padrão no código")
	}
	if cfg.PublicacaoAtiva() {
		t.Fatal("sem token de publicação, a publicação fica desligada")
	}
}

func TestValidar_TokenDePublicacao(t *testing.T) {
	tokenServico := strings.Repeat("s", TamanhoMinimoToken)
	base := Config{
		KafkaBrokers: []string{"localhost:9092"}, KafkaConsumidores: 3, TokenServico: tokenServico,
		HTTPEndereco: ":8080", HTTPEnderecoPublicacao: ":8081",
	}

	casos := []struct {
		nome     string
		token    string
		endereco string
		querErro bool
	}{
		{"vazio: publicação desligada", "", ":8081", false},
		{"token curto", strings.Repeat("p", TamanhoMinimoToken-1), ":8081", true},
		{"igual ao token de consulta", tokenServico, ":8081", true},
		{"mesma porta da consulta", strings.Repeat("p", TamanhoMinimoToken), ":8080", true},
		{"válido", strings.Repeat("p", TamanhoMinimoToken), ":8081", false},
	}

	for _, c := range casos {
		t.Run(c.nome, func(t *testing.T) {
			cfg := base
			cfg.TokenPublicacao = c.token
			cfg.HTTPEnderecoPublicacao = c.endereco
			if err := cfg.Validar(); (err != nil) != c.querErro {
				t.Fatalf("erro = %v, queria erro? %v", err, c.querErro)
			}
		})
	}
}
