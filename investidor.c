#include "bolsa.h"
#include "comunicacao.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <math.h>
#include <poll.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

static char fifo_privado_global[MAX_PATH] = "";

static void terminar_strings_resposta(
    TipoMensagem tipo_pedido,
    RespostaCorretora *resposta
) {
    resposta->id_corretora[MAX_NOME - 1] = '\0';
    resposta->id_investidor[MAX_NOME - 1] = '\0';
    resposta->mensagem[sizeof(resposta->mensagem) - 1] = '\0';

    if (resposta->tipo != MSG_RESPOSTA_OK) {
        return;
    }

    if (tipo_pedido == MSG_LISTAR_COTACOES &&
        resposta->num_elementos >= 0 &&
        resposta->num_elementos <= MAX_EMPRESAS) {
        for (int i = 0; i < resposta->num_elementos; i++) {
            resposta->dados.cotacoes[i].nome[MAX_NOME - 1] = '\0';
        }
    } else if (tipo_pedido == MSG_CONSULTAR_CARTEIRA ||
               tipo_pedido == MSG_CONSULTAR_ORDENS) {
        CarteiraInvestidor *carteira = &resposta->dados.carteira;
        carteira->id_investidor[MAX_NOME - 1] = '\0';

        if (carteira->num_ativos >= 0 &&
            carteira->num_ativos <= MAX_EMPRESAS) {
            for (int i = 0; i < carteira->num_ativos; i++) {
                carteira->acoes[i].nome_empresa[MAX_NOME - 1] = '\0';
            }
        }

        if (carteira->num_ordens_pendentes >= 0 &&
            carteira->num_ordens_pendentes <= MAX_HISTORICO) {
            for (int i = 0; i < carteira->num_ordens_pendentes; i++) {
                carteira->ordens_pendentes[i].corretora[MAX_NOME - 1] = '\0';
                carteira->ordens_pendentes[i].investidor[MAX_NOME - 1] = '\0';
                carteira->ordens_pendentes[i].nome_empresa[MAX_NOME - 1] = '\0';
            }
        }

        if (carteira->num_transacoes >= 0 &&
            carteira->num_transacoes <= MAX_HISTORICO) {
            for (int i = 0; i < carteira->num_transacoes; i++) {
                carteira->transacoes_realizadas[i].corretora[MAX_NOME - 1] = '\0';
                carteira->transacoes_realizadas[i].investidor[MAX_NOME - 1] = '\0';
                carteira->transacoes_realizadas[i].nome_empresa[MAX_NOME - 1] = '\0';
            }
        }
    }
}

static int identificador_valido(const char *identificador) {
    if (identificador[0] == '\0' ||
        strcmp(identificador, ".") == 0 ||
        strcmp(identificador, "..") == 0) {
        return 0;
    }

    for (size_t i = 0; identificador[i] != '\0'; i++) {
        if (identificador[i] == '/' ||
            identificador[i] == '\\' ||
            isspace((unsigned char) identificador[i])) {
            return 0;
        }
    }

    return 1;
}

static void tratar_sinal_saida(int sinal) {
    (void) sinal;

    if (fifo_privado_global[0] != '\0') {
        unlink(fifo_privado_global);
    }

    _exit(EXIT_FAILURE);
}

static void configurar_sinais(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = tratar_sinal_saida;
    sigemptyset(&sa.sa_mask);

    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGHUP, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
}

static int ler_linha(const char *mensagem, char *linha, size_t tamanho) {
    if (mensagem != NULL) {
        printf("%s", mensagem);
        fflush(stdout);
    }

    if (fgets(linha, (int) tamanho, stdin) == NULL) {
        return -1;
    }

    size_t comprimento = strlen(linha);
    if (comprimento > 0 && linha[comprimento - 1] == '\n') {
        linha[--comprimento] = '\0';
    } else if (!feof(stdin)) {
        int c;
        while ((c = getchar()) != '\n' && c != EOF) {
        }
        return 0;
    }

    if (comprimento > 0 && linha[comprimento - 1] == '\r') {
        linha[--comprimento] = '\0';
    }

    return 1;
}

static int converter_inteiro(const char *texto, int *valor) {
    char *fim;
    errno = 0;
    long convertido = strtol(texto, &fim, 10);

    if (texto == fim || errno == ERANGE ||
        convertido < INT_MIN || convertido > INT_MAX) {
        return 0;
    }

    while (isspace((unsigned char) *fim)) {
        fim++;
    }
    if (*fim != '\0') {
        return 0;
    }

    *valor = (int) convertido;
    return 1;
}

static int ler_inteiro(const char *mensagem, int *valor) {
    char linha[128];
    int resultado = ler_linha(mensagem, linha, sizeof(linha));

    if (resultado != 1) {
        return resultado;
    }

    return converter_inteiro(linha, valor);
}

static int ler_nome_empresa(char *destino, size_t tamanho) {
    char linha[256];
    int resultado = ler_linha("Nome da empresa: ", linha, sizeof(linha));

    if (resultado != 1) {
        return resultado;
    }

    char *inicio = linha;
    while (isspace((unsigned char) *inicio)) {
        inicio++;
    }

    char *fim = inicio + strlen(inicio);
    while (fim > inicio && isspace((unsigned char) fim[-1])) {
        fim--;
    }

    size_t comprimento = (size_t) (fim - inicio);
    if (comprimento == 0 || comprimento >= tamanho) {
        return 0;
    }

    for (size_t i = 0; i < comprimento; i++) {
        if (isspace((unsigned char) inicio[i])) {
            return 0;
        }
    }

    memcpy(destino, inicio, comprimento);
    destino[comprimento] = '\0';
    return 1;
}

static void mostrar_menu(void) {
    printf("\n========================================\n");
    printf("        BOLSA DE VALORES - INVESTIDOR\n");
    printf("========================================\n");
    printf("1. Consultar cotações atuais\n");
    printf("2. Consultar carteira de ações\n");
    printf("3. Emitir ordem de compra\n");
    printf("4. Emitir ordem de venda\n");
    printf("5. Consultar ordens pendentes e transações\n");
    printf("6. Terminar sessão\n");
    printf("========================================\n");
    printf("Escolha uma opção: ");
    fflush(stdout);
}

static int inicializar_pedido_base(
    PedidoInvestidor *pedido,
    TipoMensagem tipo,
    const char *id_corretora,
    const char *id_investidor,
    const char *fifo_privado
) {
    memset(pedido, 0, sizeof(*pedido));
    pedido->tipo = tipo;

    return copiar_texto(pedido->id_corretora, sizeof(pedido->id_corretora), id_corretora) &&
           copiar_texto(pedido->id_investidor, sizeof(pedido->id_investidor), id_investidor) &&
           copiar_texto(pedido->fifo_resposta, sizeof(pedido->fifo_resposta), fifo_privado);
}

static int ler_todos_com_timeout(
    int fd,
    void *dados,
    size_t tamanho,
    int timeout_ms
) {
    if (timeout_ms < 0 || (dados == NULL && tamanho > 0)) {
        errno = EINVAL;
        return 0;
    }
    if (tamanho == 0) {
        return 1;
    }

    struct timespec deadline;
    if (clock_gettime(CLOCK_MONOTONIC, &deadline) != 0) {
        return 0;
    }
    deadline.tv_sec += timeout_ms / 1000;
    deadline.tv_nsec += (long) (timeout_ms % 1000) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }

    char *destino = dados;
    size_t total_lido = 0;
    while (total_lido < tamanho) {
        struct timespec agora;
        if (clock_gettime(CLOCK_MONOTONIC, &agora) != 0) {
            return 0;
        }

        long long restante_ns =
            ((long long) deadline.tv_sec - (long long) agora.tv_sec) *
                1000000000LL +
            ((long long) deadline.tv_nsec - (long long) agora.tv_nsec);
        if (restante_ns <= 0) {
            errno = ETIMEDOUT;
            return 0;
        }

        int restante_ms = (int) ((restante_ns + 999999LL) / 1000000LL);
        struct pollfd pfd = {
            .fd = fd,
            .events = POLLIN
        };
        int pronto = poll(&pfd, 1, restante_ms);
        if (pronto < 0) {
            if (errno == EINTR) {
                continue;
            }
            return 0;
        }
        if (pronto == 0) {
            errno = ETIMEDOUT;
            return 0;
        }
        if (pfd.revents & POLLNVAL) {
            errno = EBADF;
            return 0;
        }
        if ((pfd.revents & POLLERR) && !(pfd.revents & POLLIN)) {
            errno = EIO;
            return 0;
        }
        if (!(pfd.revents & (POLLIN | POLLHUP))) {
            continue;
        }

        ssize_t resultado = read(fd, destino + total_lido, tamanho - total_lido);
        if (resultado < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
                continue;
            }
            return 0;
        }
        if (resultado == 0) {
            errno = ECONNRESET;
            return 0;
        }

        total_lido += (size_t) resultado;
    }

    return 1;
}

static int enviar_pedido(
    const char *fifo_publico,
    const PedidoInvestidor *pedido,
    RespostaCorretora *resposta
) {
    int fd_privado = -1;

    if (resposta != NULL) {
        /*
         * O_RDWR mantém uma extremidade de escrita aberta no próprio
         * investidor e evita EOF antes de a corretora responder.
         */
        fd_privado = open(pedido->fifo_resposta, O_RDWR);
        if (fd_privado < 0) {
            perror("Erro ao abrir o FIFO privado do investidor");
            return 0;
        }
    }

    // O_NONBLOCK evita congelar o investidor se o FIFO existir mas a corretora estiver morta
    int fd_publico = open(fifo_publico, O_WRONLY | O_NONBLOCK);

    if (fd_publico < 0) {
        if (errno == ENXIO || errno == ENOENT) {
            fprintf(stderr, "Erro: corretora offline ou indisponível.\n");
        } else {
            perror("Erro ao abrir o FIFO da corretora");
        }
        if (fd_privado >= 0) {
            close(fd_privado);
        }
        return 0;
    }

    // Repor modo bloqueante após confirmar que a corretora está ativa a escutar
    int flags = fcntl(fd_publico, F_GETFL, 0);
    if (flags >= 0) {
        fcntl(fd_publico, F_SETFL, flags & ~O_NONBLOCK);
    }

    int sucesso = escrever_todos(fd_publico, pedido, sizeof(*pedido));
    close(fd_publico);

    if (!sucesso) {
        perror("Erro ao enviar pedido para a corretora");
        if (fd_privado >= 0) {
            close(fd_privado);
        }
        return 0;
    }

    if (resposta == NULL) {
        return 1;
    }

    memset(resposta, 0, sizeof(*resposta));
    sucesso = ler_todos_com_timeout(
        fd_privado,
        resposta,
        sizeof(*resposta),
        5000
    );
    int erro_leitura = errno;
    close(fd_privado);

    if (!sucesso) {
        if (erro_leitura == ETIMEDOUT) {
            fprintf(
                stderr,
                "Erro: tempo limite esgotado à espera da resposta completa da corretora.\n"
            );
        } else {
            errno = erro_leitura;
            perror("Erro ao receber resposta da corretora");
        }
        return 0;
    }
    terminar_strings_resposta(pedido->tipo, resposta);

    return 1;
}

static int ler_quantidade_positiva(const char *mensagem, int *valor) {
    int resultado = ler_inteiro(mensagem, valor);
    if (resultado < 0) {
        return -1;
    }

    if (resultado == 0 || *valor <= 0) {
        printf("Quantidade inválida. Introduza um número inteiro positivo.\n");
        return 0;
    }

    return 1;
}

static int ler_preco_positivo(const char *mensagem, float *valor) {
    char linha[128];
    int resultado = ler_linha(mensagem, linha, sizeof(linha));
    if (resultado < 0) {
        return -1;
    }
    if (resultado == 0) {
        printf("Preço inválido. Introduza um valor numérico igual ou superior a 0.01.\n");
        return 0;
    }

    char *fim;
    errno = 0;
    float convertido = strtof(linha, &fim);
    if (fim == linha) {
        printf("Preço inválido. Introduza um valor numérico igual ou superior a 0.01.\n");
        return 0;
    }

    while (isspace((unsigned char) *fim)) {
        fim++;
    }

    if (*fim != '\0' || errno == ERANGE ||
        !isfinite(convertido) || convertido < 0.01f) {
        printf("Preço inválido. Introduza um valor numérico igual ou superior a 0.01.\n");
        return 0;
    }

    *valor = convertido;
    return 1;
}

static void mostrar_cotacoes(const RespostaCorretora *resposta) {
    if (resposta->num_elementos < 0 || resposta->num_elementos > MAX_EMPRESAS) {
        fprintf(stderr, "Resposta inválida: número de cotações fora dos limites.\n");
        return;
    }

    printf("\n--- TABELA DE COTAÇÕES ---\n");

    if (resposta->num_elementos == 0) {
        printf("Sem empresas cotadas disponíveis.\n");
        return;
    }

    for (int i = 0; i < resposta->num_elementos; i++) {
        printf(
            "Empresa: %-15s | Disponíveis: %-8d | Nominal: %-7.2f | Última cotação: %-7.2f\n",
            resposta->dados.cotacoes[i].nome,
            resposta->dados.cotacoes[i].acoes_disponiveis,
            resposta->dados.cotacoes[i].valor_nominal,
            resposta->dados.cotacoes[i].ultima_cotacao
        );
    }
}

static void mostrar_carteira(const RespostaCorretora *resposta) {
    const CarteiraInvestidor *carteira = &resposta->dados.carteira;

    if (carteira->num_ativos < 0 || carteira->num_ativos > MAX_EMPRESAS) {
        fprintf(stderr, "Resposta inválida: número de ativos na carteira fora dos limites.\n");
        return;
    }

    printf("\n--- CARTEIRA DE AÇÕES (%s) ---\n", carteira->id_investidor);

    if (carteira->num_ativos == 0) {
        printf("A carteira não possui ações de momento.\n");
        return;
    }

    for (int i = 0; i < carteira->num_ativos; i++) {
        printf(
            "Empresa: %-15s | Quantidade: %d\n",
            carteira->acoes[i].nome_empresa,
            carteira->acoes[i].quantidade
        );
    }
}

static const char *descricao_tipo_ordem(char tipo) {
    return tipo == 'C' ? "COMPRA" :
           tipo == 'V' ? "VENDA " : "DESCONHECIDO";
}

static void mostrar_ordens_e_transacoes(const RespostaCorretora *resposta) {
    const CarteiraInvestidor *carteira = &resposta->dados.carteira;

    if (carteira->num_ordens_pendentes < 0 ||
        carteira->num_ordens_pendentes > MAX_HISTORICO ||
        carteira->num_transacoes < 0 ||
        carteira->num_transacoes > MAX_HISTORICO) {
        fprintf(stderr, "Resposta inválida: limites de histórico inconsistentes.\n");
        return;
    }

    printf("\n--- ORDENS PENDENTES ---\n");
    if (carteira->num_ordens_pendentes == 0) {
        printf("Sem ordens pendentes.\n");
    } else {
        for (int i = 0; i < carteira->num_ordens_pendentes; i++) {
            const OrdemCV *ord = &carteira->ordens_pendentes[i];
            const char *tipo = descricao_tipo_ordem(ord->tipo);
            printf(
                "[%-6s] Ordem: #%d | Empresa: %-15s | Qtd: %-6d | Preço pretendido: %.2f\n",
                tipo,
                ord->id_ordem,
                ord->nome_empresa,
                ord->quantidade,
                ord->preco
            );
        }
    }

    printf("\n--- TRANSAÇÕES REALIZADAS ---\n");
    if (carteira->num_transacoes == 0) {
        printf("Sem transações realizadas.\n");
    } else {
        for (int i = 0; i < carteira->num_transacoes; i++) {
            const NotificacaoOrdemCV *tr = &carteira->transacoes_realizadas[i];
            const char *tipo = descricao_tipo_ordem(tr->tipo);
            printf(
                "[%-6s] Ordem: #%d | Empresa: %-15s | Qtd: %-6d | Preço definitivo: %.2f\n",
                tipo,
                tr->id_ordem,
                tr->nome_empresa,
                tr->quantidade,
                tr->preco_definitivo
            );
        }
    }
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        fprintf(stderr, "Uso correto: %s <id_corretora> <id_investidor>\n", argv[0]);
        return EXIT_FAILURE;
    }

    configurar_sinais();

    char id_corretora[MAX_NOME];
    char id_investidor[MAX_NOME];

    if (!copiar_texto(id_corretora, sizeof(id_corretora), argv[1]) ||
        !copiar_texto(id_investidor, sizeof(id_investidor), argv[2])) {
        fprintf(stderr, "Erro: identificador demasiado comprido.\n");
        return EXIT_FAILURE;
    }
    if (!identificador_valido(id_corretora) ||
        !identificador_valido(id_investidor)) {
        fprintf(stderr, "Erro: identificador inválido.\n");
        return EXIT_FAILURE;
    }

    char fifo_publico[MAX_PATH];
    char fifo_privado[MAX_PATH];

    int tamanho = snprintf(
        fifo_publico, sizeof(fifo_publico),
        "%s%s", FIFO_CORRETORA_PREFIX, id_corretora
    );
    if (tamanho < 0 || (size_t) tamanho >= sizeof(fifo_publico)) {
        fprintf(stderr, "Erro: caminho do FIFO da corretora demasiado longo.\n");
        return EXIT_FAILURE;
    }

    tamanho = snprintf(
        fifo_privado, sizeof(fifo_privado),
        "%s%s_%ld", FIFO_INVESTIDOR_PREFIX, id_corretora, (long) getpid()
    );
    if (tamanho < 0 || (size_t) tamanho >= sizeof(fifo_privado)) {
        fprintf(stderr, "Erro: caminho do FIFO privado demasiado longo.\n");
        return EXIT_FAILURE;
    }

    unlink(fifo_privado);
    if (mkfifo(fifo_privado, 0600) < 0) {
        perror("Erro ao criar o FIFO privado do investidor");
        return EXIT_FAILURE;
    }

    if (!copiar_texto(fifo_privado_global, sizeof(fifo_privado_global), fifo_privado)) {
        fprintf(stderr, "Erro ao guardar o caminho do FIFO privado.\n");
        unlink(fifo_privado);
        return EXIT_FAILURE;
    }

    // 1. Login com confirmação obrigatória da corretora
    PedidoInvestidor pedido;
    RespostaCorretora resposta;

    if (!inicializar_pedido_base(
            &pedido, MSG_LOGIN_INVESTIDOR, id_corretora, id_investidor, fifo_privado
        )) {
        fprintf(stderr, "Erro ao preparar pedido de login.\n");
        unlink(fifo_privado);
        return EXIT_FAILURE;
    }

    if (!enviar_pedido(fifo_publico, &pedido, &resposta)) {
        unlink(fifo_privado);
        return EXIT_FAILURE;
    }

    if (resposta.tipo != MSG_RESPOSTA_OK) {
        fprintf(stderr, "Login rejeitado pela corretora: %s\n", resposta.mensagem);
        unlink(fifo_privado);
        return EXIT_FAILURE;
    }

    printf("\nInvestidor '%s' ligado à corretora '%s': %s\n",
           id_investidor, id_corretora, resposta.mensagem);

    // 2. Ciclo principal de interação
    int opcao = 0;

    do {
        mostrar_menu();

        int resultado_opcao = ler_inteiro(NULL, &opcao);
        if (resultado_opcao < 0) {
            opcao = 6; // Trata Ctrl+D como saída ordeira
        } else if (resultado_opcao == 0) {
            printf("Opção inválida.\n");
            continue;
        }

        if (!inicializar_pedido_base(
                &pedido, MSG_INVALIDA, id_corretora, id_investidor, fifo_privado
            )) {
            fprintf(stderr, "Erro interno ao preparar o pedido.\n");
            break;
        }

        switch (opcao) {
            case 1:
                pedido.tipo = MSG_LISTAR_COTACOES;
                break;

            case 2:
                pedido.tipo = MSG_CONSULTAR_CARTEIRA;
                break;

            case 3:
            case 4: {
                pedido.tipo = MSG_EMITIR_ORDEM;
                pedido.ordem.tipo = (opcao == 3) ? 'C' : 'V';

                if (!copiar_texto(pedido.ordem.corretora, sizeof(pedido.ordem.corretora), id_corretora) ||
                    !copiar_texto(pedido.ordem.investidor, sizeof(pedido.ordem.investidor), id_investidor)) {
                    fprintf(stderr, "Erro ao preparar os identificadores da ordem.\n");
                    continue;
                }

                int res_nome = ler_nome_empresa(
                    pedido.ordem.nome_empresa,
                    sizeof(pedido.ordem.nome_empresa)
                );
                if (res_nome < 0) {
                    opcao = 6;
                    pedido.tipo = MSG_TERMINAR_SESSAO;
                    break;
                }
                if (res_nome != 1) {
                    printf("Nome da empresa inválido ou demasiado comprido.\n");
                    continue;
                }

                int res_qtd = ler_quantidade_positiva("Quantidade de ações: ", &pedido.ordem.quantidade);
                if (res_qtd < 0) {
                    opcao = 6;
                    pedido.tipo = MSG_TERMINAR_SESSAO;
                    break;
                }
                if (res_qtd == 0) {
                    continue;
                }

                int res_preco = ler_preco_positivo("Preço unitário pretendido: ", &pedido.ordem.preco);
                if (res_preco < 0) {
                    opcao = 6;
                    pedido.tipo = MSG_TERMINAR_SESSAO;
                    break;
                }
                if (res_preco == 0) {
                    continue;
                }
                break;
            }

            case 5:
                pedido.tipo = MSG_CONSULTAR_ORDENS;
                break;

            case 6:
                pedido.tipo = MSG_TERMINAR_SESSAO;
                break;

            default:
                printf("Opção desconhecida.\n");
                continue;
        }

        if (opcao == 6) {
            if (!enviar_pedido(fifo_publico, &pedido, &resposta)) {
                fprintf(stderr, "Aviso: não foi possível confirmar o fecho junto da corretora.\n");
            } else {
                printf("\n[RESPOSTA DA CORRETORA] %s\n", resposta.mensagem);
            }
            break;
        }

        if (!enviar_pedido(fifo_publico, &pedido, &resposta)) {
            continue;
        }

        printf("\n[RESPOSTA DA CORRETORA] %s\n", resposta.mensagem);

        if (resposta.tipo != MSG_RESPOSTA_OK) {
            continue;
        }

        if (opcao == 1) {
            mostrar_cotacoes(&resposta);
        } else if (opcao == 2) {
            mostrar_carteira(&resposta);
        } else if (opcao == 5) {
            mostrar_ordens_e_transacoes(&resposta);
        }

    } while (opcao != 6);

    unlink(fifo_privado);
    fifo_privado_global[0] = '\0';
    printf("Sessão terminada.\n");
    return EXIT_SUCCESS;
}