package config

import (
	"encoding/json"
	"fmt"
	"io"
	"os"

	"api-auditoria/internal/dominio"
)

// arquivoFiltros é o formato do arquivo de filtros do executor:
//
//	{
//	  "regras": [
//	    { "acao": "solicitacao.*" },
//	    { "acao": "lote.editado", "tipo_usuario": "prefeitura" }
//	  ]
//	}
type arquivoFiltros struct {
	Regras dominio.RegrasExecucao `json:"regras"`
}

// CarregarFiltros lê as regras que decidem o que o executor pega do tópico.
// Rigoroso como o catálogo: campo com erro de digitação ou curinga mal posto
// impede o serviço de subir.
func CarregarFiltros(caminho string) (dominio.RegrasExecucao, error) {
	arquivo, err := os.Open(caminho)
	if err != nil {
		return nil, fmt.Errorf("abrir filtros de execução: %w", err)
	}
	defer arquivo.Close()

	return lerFiltros(arquivo, caminho)
}

func lerFiltros(leitor io.Reader, origem string) (dominio.RegrasExecucao, error) {
	decodificador := json.NewDecoder(leitor)
	decodificador.DisallowUnknownFields() // vale também dentro de cada regra

	var conteudo arquivoFiltros
	if err := decodificador.Decode(&conteudo); err != nil {
		return nil, fmt.Errorf("filtros %s inválidos: %w", origem, err)
	}
	for i, regra := range conteudo.Regras {
		if err := regra.Validar(); err != nil {
			return nil, fmt.Errorf("filtros %s, regra %d: %w", origem, i+1, err)
		}
	}
	// Lista vazia é permitida: o executor lê o tópico e não executa nada.
	return conteudo.Regras, nil
}
