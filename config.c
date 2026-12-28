#include "bolsa.h"

#include <ctype.h>
#include <errno.h>
#include <math.h>
#include <unistd.h>

// Função auxiliar para verificar se uma empresa existe pelo nome
static int empresa_existe(const Empresa empresas[], int num_empresas, const char *nome) {
    for (int i = 0; i < num_empresas; i++) {
        if (strcmp(empresas[i].nome, nome) == 0) {
            return 1;
        }
    }
    return 0;
}

static int linha_vazia(const char *linha) {
    for (int i = 0; linha[i] != '\0'; i++) {
        if (linha[i] != ' ' &&
            linha[i] != '\t' &&
            linha[i] != '\n' &&
            linha[i] != '\r') {
            return 0;
        }
    }

    return 1;
}

static int nome_empresa_valido(const char *nome) {
    if (nome[0] == '\0') {
        return 0;
    }

    for (size_t i = 0; nome[i] != '\0'; i++) {
        if (!isalnum((unsigned char) nome[i])) {
            return 0;
        }
    }

    return 1;
}

int verificar_solucao(const Empresa empresas[], int num_empresas, const char *ficheiro_log) {
    int erros = 0;
    char buffer_log[150];

    if (num_empresas <= 0) {
        printf("Erro: Nenhuma empresa válida foi carregada da configuração.\n");
        gravar_log(ficheiro_log, "Erro crítico: Ficheiro de configuração sem empresas válidas.");
        return 0;
    }

    for (int i = 0; i < num_empresas; i++) {
        const Empresa *empresa = &empresas[i];

        if (empresa->acoes_disponiveis < 0) {
            printf("Erro: A empresa '%s' tem ações disponíveis negativas (%d).\n", empresa->nome, empresa->acoes_disponiveis);
            snprintf(buffer_log, sizeof(buffer_log), "Erro: A empresa '%s' tem ações disponíveis negativas (%d).", empresa->nome, empresa->acoes_disponiveis);
            gravar_log(ficheiro_log, buffer_log);
            erros++;
        }
        if (!isfinite(empresa->valor_nominal) ||
            empresa->valor_nominal < 0.01f) {
            printf("Erro: A empresa '%s' tem valor nominal inválido (%.2f).\n", empresa->nome, empresa->valor_nominal);
            snprintf(buffer_log, sizeof(buffer_log), "Erro: A empresa '%s' tem valor nominal inválido (%.2f).", empresa->nome, empresa->valor_nominal);
            gravar_log(ficheiro_log, buffer_log);
            erros++;
        }
        if (!isfinite(empresa->ultima_cotacao) ||
            empresa->ultima_cotacao < 0.01f) {
            printf("Erro: A empresa '%s' tem última cotação inválida (%.2f).\n", empresa->nome, empresa->ultima_cotacao);
            snprintf(buffer_log, sizeof(buffer_log), "Erro: A empresa '%s' tem última cotação inválida (%.2f).", empresa->nome, empresa->ultima_cotacao);
            gravar_log(ficheiro_log, buffer_log);
            erros++;
        }
    }

    if (erros == 0) {
        printf("Verificação: solução correta.\n");
        gravar_log(ficheiro_log, "Verificação da configuração: solução correta.");
        return 1;
    } else {
        printf("Verificação: errada em %d números.\n", erros);
        snprintf(buffer_log, sizeof(buffer_log), "Verificação da configuração: errada em %d números.", erros);
        gravar_log(ficheiro_log, buffer_log);
        return 0;
    }
}

int carregar_empresas(const char* ficheiro, Empresa empresas[], int* num_empresas, const char *ficheiro_log) {
    FILE *file = fopen(ficheiro, "r");
    if (file == NULL) {
        char erro[150];
        snprintf(erro, sizeof(erro), "Erro crítico: Falha ao abrir o ficheiro de configuração '%s'.", ficheiro);
        gravar_log(ficheiro_log, erro);
        return 0;
    }

    char linha[256];
    *num_empresas = 0;
    int numero_linha = 0;
    int erro_configuracao = 0;
    Empresa empresa_lida;

    while (*num_empresas < MAX_EMPRESAS && fgets(linha, sizeof(linha), file)) {
        numero_linha++;

        if (strchr(linha, '\n') == NULL && !feof(file)) {
            int caractere;
            while ((caractere = fgetc(file)) != '\n' && caractere != EOF) {
            }

            char erro[150];
            snprintf(
                erro,
                sizeof(erro),
                "Erro: linha demasiado longa (%d) no ficheiro de configuração.",
                numero_linha
            );
            gravar_log(ficheiro_log, erro);
            erro_configuracao = 1;
            continue;
        }

        if (linha_vazia(linha)) {
            continue;
        }

        memset(&empresa_lida, 0, sizeof(empresa_lida));
        char token_nome[sizeof(linha)] = "";
        char token_acoes[sizeof(linha)];
        char token_valor_nominal[sizeof(linha)];
        char token_ultima_cotacao[sizeof(linha)];
        char extra;

        int campos = sscanf(
            linha,
            "%255s %255s %255s %255s %c",
            token_nome,
            token_acoes,
            token_valor_nominal,
            token_ultima_cotacao,
            &extra
        );

        if (campos > 0 && strlen(token_nome) >= MAX_NOME) {
            char erro[150];
            snprintf(
                erro,
                sizeof(erro),
                "Erro: nome de empresa demasiado comprido na linha %d.",
                numero_linha
            );
            gravar_log(ficheiro_log, erro);
            erro_configuracao = 1;
            continue;
        }

        if (campos == 4) {
            memcpy(
                empresa_lida.nome,
                token_nome,
                strlen(token_nome) + 1
            );

            char *fim;
            errno = 0;
            long acoes = strtol(token_acoes, &fim, 10);
            int valores_validos =
                fim != token_acoes &&
                *fim == '\0' &&
                errno != ERANGE &&
                acoes >= 0 &&
                acoes <= INT_MAX;

            errno = 0;
            float valor_nominal = strtof(token_valor_nominal, &fim);
            valores_validos = valores_validos &&
                fim != token_valor_nominal &&
                *fim == '\0' &&
                errno != ERANGE &&
                isfinite(valor_nominal) &&
                valor_nominal >= 0.01f;

            errno = 0;
            float ultima_cotacao = strtof(token_ultima_cotacao, &fim);
            valores_validos = valores_validos &&
                fim != token_ultima_cotacao &&
                *fim == '\0' &&
                errno != ERANGE &&
                isfinite(ultima_cotacao) &&
                ultima_cotacao >= 0.01f;

            if (!valores_validos) {
                char erro[150];
                snprintf(
                    erro,
                    sizeof(erro),
                    "Aviso: Formato ou valor numérico inválido na linha %d do ficheiro de configuração.",
                    numero_linha
                );
                gravar_log(ficheiro_log, erro);
                erro_configuracao = 1;
                continue;
            }

            empresa_lida.acoes_disponiveis = (int) acoes;
            empresa_lida.valor_nominal = valor_nominal;
            empresa_lida.ultima_cotacao = ultima_cotacao;

            if (!nome_empresa_valido(empresa_lida.nome)) {
                char erro[180];

                snprintf(
                    erro,
                    sizeof(erro),
                    "Erro: nome de empresa inválido na linha %d: %s.",
                    numero_linha,
                    empresa_lida.nome
                );
                gravar_log(ficheiro_log, erro);
                erro_configuracao = 1;
                continue;
            }

            if (empresa_existe(empresas, *num_empresas, empresa_lida.nome)) {
                char erro[180];

                snprintf(
                    erro,
                    sizeof(erro),
                    "Erro: Nome de empresa duplicado na linha %d: %s.",
                    numero_linha,
                    empresa_lida.nome
                );
                gravar_log(ficheiro_log, erro);
                erro_configuracao = 1;
                continue;
            }

            empresas[*num_empresas] = empresa_lida;
            (*num_empresas)++;
        } else {
            char erro[150];
            snprintf(
                erro,
                sizeof(erro),
                "Aviso: Formato inválido na linha %d do ficheiro de configuração.",
                numero_linha
            );
            gravar_log(ficheiro_log, erro);
            erro_configuracao = 1;
        }
    }

    // Verifica se existem dados para além da capacidade suportada.
    if (*num_empresas == MAX_EMPRESAS) {
        while (fgets(linha, sizeof(linha), file) != NULL) {
            if (!linha_vazia(linha)) {
                gravar_log(ficheiro_log, "Erro: o ficheiro contém mais empresas do que o limite suportado.");
                erro_configuracao = 1;
                break;
            }
        }
    }   

    fclose(file);

    if (erro_configuracao) {
        return 0;
    }
    
    char msg_sucesso[150];
    snprintf(msg_sucesso, sizeof(msg_sucesso), "Configuração carregada com sucesso: %d empresas lidas.", *num_empresas);
    gravar_log(ficheiro_log, msg_sucesso);

    return verificar_solucao(empresas, *num_empresas, ficheiro_log);
}

int guardar_empresas(const char *ficheiro, const Empresa empresas[], int num_empresas, const char *ficheiro_log) {
    char ficheiro_tmp[256];
    int tamanho = snprintf(ficheiro_tmp, sizeof(ficheiro_tmp), "%s.tmp", ficheiro);

    if (tamanho < 0 || (size_t) tamanho >= sizeof(ficheiro_tmp)) {
        gravar_log(ficheiro_log, "Erro crítico: caminho do ficheiro temporário demasiado longo.");
        return 0;
    }

    FILE *file = fopen(ficheiro_tmp, "w");
    if (file == NULL) {
        char erro[350];
        snprintf(erro, sizeof(erro), "Erro crítico: Falha ao criar o ficheiro temporário '%s'.", ficheiro_tmp);
        gravar_log(ficheiro_log, erro);
        return 0;
    }

    int em_escrita = 1;

    for (int i = 0; i < num_empresas; i++) {
        if(fprintf(file, "%s %d %.2f %.2f\n",
            empresas[i].nome,
            empresas[i].acoes_disponiveis,
            empresas[i].valor_nominal,
            empresas[i].ultima_cotacao) < 0) {
                em_escrita = 0;
                break;
            }
    }

    if (fclose(file) != 0 ) {
        em_escrita = 0;
    } 

    if (!em_escrita) {
        gravar_log(ficheiro_log, "Erro crítico: Falha ao escrever no ficheiro temporário.");
        unlink(ficheiro_tmp);
        return 0;
    }

    if (rename(ficheiro_tmp, ficheiro) != 0) {
        char erro[350];
        snprintf(erro, sizeof(erro), "Erro crítico: Falha ao substituir '%s' pelo temporário.", ficheiro);        
        gravar_log(ficheiro_log, erro);
        unlink(ficheiro_tmp);
        return 0;
    }

    char msg[350];
    snprintf(msg, sizeof(msg), "Configuração guardada com sucesso: %d empresas no ficheiro '%s'.", num_empresas, ficheiro);
    gravar_log(ficheiro_log, msg);
    return 1;
}

int validar_ordem(OrdemCV ordem, const Empresa empresas[], int num_empresas, char *motivo, size_t tam_motivo) {
    ordem.corretora[MAX_NOME - 1] = '\0';
    ordem.investidor[MAX_NOME - 1] = '\0';
    ordem.nome_empresa[MAX_NOME - 1] = '\0';

    // Verifica se os campos obrigatórios estão preenchidos
    if (ordem.corretora[0] == '\0' || ordem.investidor[0] == '\0' || ordem.nome_empresa[0] == '\0') {
        if (motivo != NULL && tam_motivo > 0) {
            snprintf(motivo, tam_motivo, "Erro: Ordem inválida - campos obrigatórios não preenchidos.");
        }
        return 0;
    }
    
    // Verifica se o tipo de ordem é válido ('C' ou 'V')
    if (ordem.tipo != 'C' && ordem.tipo != 'V') {
        if (motivo != NULL && tam_motivo > 0) {
            snprintf(
                motivo,
                tam_motivo,
                "Ordem INVÁLIDA [%s/%s]: Tipo de operação '%c' desconhecido.",
                ordem.corretora,
                ordem.investidor,
                ordem.tipo
            );
        }
        return 0;
    }
    
    // Verifica se a quantidade e o preço são positivos
    if (ordem.quantidade <= 0 ||
        !isfinite(ordem.preco) ||
        ordem.preco < 0.01f) {
        if (motivo != NULL && tam_motivo > 0) {
            snprintf(
                motivo,
                tam_motivo,
                "Ordem INVÁLIDA [%s/%s | %s]: Valores incoerentes (Qtd: %d | Preço: %.2f).",
                ordem.corretora,
                ordem.investidor,
                ordem.nome_empresa,
                ordem.quantidade,
                ordem.preco
            );
        }
        return 0;
    }

    
    if (!empresa_existe(empresas, num_empresas, ordem.nome_empresa)) {
        if (motivo != NULL && tam_motivo > 0) {
            snprintf(
                motivo,
                tam_motivo,
                "Ordem INVÁLIDA [%s/%s]: Empresa '%s' não encontrada.",
                ordem.corretora,
                ordem.investidor,
                ordem.nome_empresa
            );
        }
        return 0;
    }


    // Se todas as verificações passaram, a ordem é válida
    if (motivo != NULL && tam_motivo > 0) {
        snprintf(
            motivo,
            tam_motivo,
            "Ordem VÁLIDA [%s/%s]: %c | Empresa: %s | Qtd: %d | Preço: %.2f",
            ordem.corretora,
            ordem.investidor,
            ordem.tipo,
            ordem.nome_empresa,
            ordem.quantidade,
            ordem.preco
        );
    }

    return 1;
}
