#include "bolsa.h"
#include "comunicacao.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#define MAX_PEDIDOS_PENDENTES_BV 128

typedef struct {
    int ativo;
    int id_pedido;
    PedidoInvestidor pedido;
} PedidoPendenteBV;

static ListaCarteiras lista_carteiras;
static PedidoPendenteBV pedidos_pendentes_bv[MAX_PEDIDOS_PENDENTES_BV];
static pthread_mutex_t mutex_pedidos_bv;
static int proximo_id_pedido = 1;

_Static_assert(ATOMIC_INT_LOCK_FREE == 2, "Os atomics da corretora têm de ser lock-free.");
static _Atomic sig_atomic_t em_execucao = 1;
static atomic_int bv_ativa = 1;

static void terminar_strings_pedido(PedidoInvestidor *pedido) {
    pedido->id_corretora[MAX_NOME - 1] = '\0';
    pedido->id_investidor[MAX_NOME - 1] = '\0';
    pedido->fifo_resposta[MAX_PATH - 1] = '\0';
    pedido->ordem.corretora[MAX_NOME - 1] = '\0';
    pedido->ordem.investidor[MAX_NOME - 1] = '\0';
    pedido->ordem.nome_empresa[MAX_NOME - 1] = '\0';
}

static void terminar_strings_mensagem(
    MensagemBolsaValores *mensagem,
    TipoMensagem tipo_pedido
) {
    mensagem->id_corretora[MAX_NOME - 1] = '\0';
    mensagem->mensagem[sizeof(mensagem->mensagem) - 1] = '\0';

    if (mensagem->tipo == MSG_NOTIFICACAO_TRANSACAO) {
        mensagem->dados.notificacao.corretora[MAX_NOME - 1] = '\0';
        mensagem->dados.notificacao.investidor[MAX_NOME - 1] = '\0';
        mensagem->dados.notificacao.nome_empresa[MAX_NOME - 1] = '\0';
    } else if (mensagem->tipo == MSG_RESPOSTA_OK &&
               tipo_pedido == MSG_EMITIR_ORDEM) {
        mensagem->dados.ordem.corretora[MAX_NOME - 1] = '\0';
        mensagem->dados.ordem.investidor[MAX_NOME - 1] = '\0';
        mensagem->dados.ordem.nome_empresa[MAX_NOME - 1] = '\0';
    } else if (mensagem->tipo == MSG_RESPOSTA_OK &&
               tipo_pedido == MSG_LISTAR_COTACOES &&
               mensagem->num_elementos >= 0 &&
               mensagem->num_elementos <= MAX_EMPRESAS) {
        for (int i = 0; i < mensagem->num_elementos; i++) {
            mensagem->dados.cotacoes[i].nome[MAX_NOME - 1] = '\0';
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

static void tratar_sinal_encerramento(int sinal) {
    (void) sinal;
    atomic_store(&em_execucao, 0);
}

static void configurar_sinais(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = tratar_sinal_encerramento;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; // Sem SA_RESTART para interromper o poll() imediatamente

    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGHUP, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
}

static void inicializar_corretora(void) {
    memset(&lista_carteiras, 0, sizeof(lista_carteiras));
    memset(pedidos_pendentes_bv, 0, sizeof(pedidos_pendentes_bv));

    if (pthread_mutex_init(&lista_carteiras.mutex, NULL) != 0) {
        fprintf(stderr, "Erro ao inicializar o mutex das carteiras.\n");
        exit(EXIT_FAILURE);
    }

    if (pthread_mutex_init(&mutex_pedidos_bv, NULL) != 0) {
        fprintf(stderr, "Erro ao inicializar o mutex dos pedidos pendentes da BV.\n");
        pthread_mutex_destroy(&lista_carteiras.mutex);
        exit(EXIT_FAILURE);
    }
}

static int criar_ou_validar_carteira(const char *id_investidor) {
    pthread_mutex_lock(&lista_carteiras.mutex);

    for (int i = 0; i < lista_carteiras.num_carteiras; i++) {
        if (strcmp(lista_carteiras.carteiras[i].id_investidor, id_investidor) == 0) {
            pthread_mutex_unlock(&lista_carteiras.mutex);
            return 1; // Carteira já existente
        }
    }

    if (lista_carteiras.num_carteiras >= MAX_INVESTIDORES) {
        pthread_mutex_unlock(&lista_carteiras.mutex);
        return 0; // Limite atingido
    }

    CarteiraInvestidor *nova = &lista_carteiras.carteiras[lista_carteiras.num_carteiras];
    memset(nova, 0, sizeof(*nova));

    if (!copiar_texto(nova->id_investidor, sizeof(nova->id_investidor), id_investidor)) {
        pthread_mutex_unlock(&lista_carteiras.mutex);
        return 0;
    }

    lista_carteiras.num_carteiras++;
    pthread_mutex_unlock(&lista_carteiras.mutex);
    return 1;
}

static int copiar_carteira(const char *id_investidor, CarteiraInvestidor *destino) {
    pthread_mutex_lock(&lista_carteiras.mutex);

    for (int i = 0; i < lista_carteiras.num_carteiras; i++) {
        if (strcmp(lista_carteiras.carteiras[i].id_investidor, id_investidor) == 0) {
            *destino = lista_carteiras.carteiras[i]; // Cópia segura dentro da secção crítica
            pthread_mutex_unlock(&lista_carteiras.mutex);
            return 1;
        }
    }

    pthread_mutex_unlock(&lista_carteiras.mutex);
    return 0;
}

static void registar_ordem_pendente_local(
    const char *id_investidor,
    const OrdemCV *ordem,
    const char *log_corretora
) {
    int limite_atingido = 0;
    pthread_mutex_lock(&lista_carteiras.mutex);

    for (int i = 0; i < lista_carteiras.num_carteiras; i++) {
        CarteiraInvestidor *carteira = &lista_carteiras.carteiras[i];
        if (strcmp(carteira->id_investidor, id_investidor) == 0) {
            if (carteira->num_ordens_pendentes < MAX_HISTORICO) {
                carteira->ordens_pendentes[carteira->num_ordens_pendentes] = *ordem;
                carteira->num_ordens_pendentes++;
            } else {
                limite_atingido = 1;
            }
            break;
        }
    }

    pthread_mutex_unlock(&lista_carteiras.mutex);
    if (limite_atingido) {
        gravar_log(
            log_corretora,
            "Aviso: limite de ordens pendentes atingido para o investidor."
        );
    }
}

static int criar_fifo_publico_seguro(const char *fifo_publico) {
    if (mkfifo(fifo_publico, 0666) == 0) {
        return 1;
    }

    if (errno != EEXIST) {
        perror("Corretora: erro ao criar FIFO público");
        return 0;
    }

    // Verificar se outra corretora está ativamente a escutar este FIFO
    int fd_teste = open(fifo_publico, O_WRONLY | O_NONBLOCK);
    if (fd_teste >= 0) {
        close(fd_teste);
        fprintf(stderr, "Erro: já existe uma corretora ativa com este identificador (%s).\n", fifo_publico);
        return 0;
    }

    if (errno != ENXIO) {
        perror("Corretora: erro ao validar FIFO existente");
        return 0;
    }

    // FIFO órfão de uma execução terminada abruptamente: seguro remover e recriar
    if (unlink(fifo_publico) < 0) {
        perror("Corretora: erro ao remover FIFO órfão");
        return 0;
    }

    if (mkfifo(fifo_publico, 0666) < 0) {
        perror("Corretora: erro ao recriar FIFO público");
        return 0;
    }

    return 1;
}

static int ligar_bolsa_valores(const char *id_corretora, const char *ip_bv, const char *log_corretora) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("Corretora: erro ao criar socket TCP");
        gravar_log(log_corretora, "Erro: falha ao criar socket TCP.");
        return -1;
    }

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(PORTA_BV);

    if (inet_pton(AF_INET, ip_bv, &server_addr.sin_addr) <= 0) {
        fprintf(stderr, "Corretora: endereço IP inválido '%s'.\n", ip_bv);
        close(sock);
        return -1;
    }

    if (connect(sock, (struct sockaddr *) &server_addr, sizeof(server_addr)) < 0) {
        perror("Corretora: falha ao ligar à Bolsa de Valores");
        gravar_log(log_corretora, "Erro: falha ao estabelecer ligação TCP com a BV.");
        close(sock);
        return -1;
    }

    MensagemBolsaValores registo;
    memset(&registo, 0, sizeof(registo));
    registo.tipo = MSG_REGISTAR_CORRETORA;
    copiar_texto(registo.id_corretora, sizeof(registo.id_corretora), id_corretora);

    if (!escrever_todos(sock, &registo, sizeof(registo))) {
        fprintf(stderr, "Corretora: erro ao enviar pedido de registo à BV.\n");
        gravar_log(log_corretora, "Erro: falha ao enviar registo à BV.");
        close(sock);
        return -1;
    }

    MensagemBolsaValores resposta_registo;
    memset(&resposta_registo, 0, sizeof(resposta_registo));

    if (!ler_todos(sock, &resposta_registo, sizeof(resposta_registo))) {
        fprintf(stderr, "Corretora: a BV encerrou a ligação durante o registo.\n");
        gravar_log(log_corretora, "Erro: sem resposta da BV ao registo.");
        close(sock);
        return -1;
    }
    terminar_strings_mensagem(&resposta_registo, MSG_INVALIDA);

    if (resposta_registo.tipo != MSG_RESPOSTA_OK) {
        fprintf(stderr, "Corretora: registo rejeitado pela BV: %s\n", resposta_registo.mensagem);
        gravar_log(log_corretora, resposta_registo.mensagem);
        close(sock);
        return -1;
    }

    printf("Registada na Bolsa de Valores (%s:%d): %s\n", ip_bv, PORTA_BV, resposta_registo.mensagem);
    gravar_log(log_corretora, "Registo na Bolsa de Valores concluído com sucesso.");
    return sock;
}

static void registar_notificacao_bv(
    const MensagemBolsaValores *mensagem,
    const char *log_corretora
) {
    char mensagem_log[256];

    snprintf(
        mensagem_log,
        sizeof(mensagem_log),
        "Notificação recebida da BV para '%s': %d ações de '%s' a %.2f.",
        mensagem->dados.notificacao.investidor,
        mensagem->dados.notificacao.quantidade,
        mensagem->dados.notificacao.nome_empresa,
        mensagem->dados.notificacao.preco_definitivo
    );
    gravar_log(log_corretora, mensagem_log);
}

enum {
    PEDIDO_BV_RESERVADO = 1,
    PEDIDO_BV_TABELA_CHEIA = 0,
    PEDIDO_BV_INATIVA = -1,
    PEDIDO_BV_IDS_ESGOTADOS = -2
};

static int reservar_pedido_pendente_bv(
    const PedidoInvestidor *pedido,
    int *id_pedido
) {
    pthread_mutex_lock(&mutex_pedidos_bv);

    if (!atomic_load(&em_execucao) || !atomic_load(&bv_ativa)) {
        pthread_mutex_unlock(&mutex_pedidos_bv);
        return PEDIDO_BV_INATIVA;
    }

    int indice_livre = -1;
    for (int i = 0; i < MAX_PEDIDOS_PENDENTES_BV; i++) {
        if (!pedidos_pendentes_bv[i].ativo) {
            indice_livre = i;
            break;
        }
    }
    if (indice_livre < 0) {
        pthread_mutex_unlock(&mutex_pedidos_bv);
        return PEDIDO_BV_TABELA_CHEIA;
    }
    if (proximo_id_pedido <= 0) {
        pthread_mutex_unlock(&mutex_pedidos_bv);
        return PEDIDO_BV_IDS_ESGOTADOS;
    }

    PedidoPendenteBV *slot = &pedidos_pendentes_bv[indice_livre];
    slot->ativo = 1;
    slot->id_pedido = proximo_id_pedido;
    slot->pedido = *pedido;
    *id_pedido = proximo_id_pedido;
    if (proximo_id_pedido == INT_MAX) {
        proximo_id_pedido = 0;
    } else {
        proximo_id_pedido++;
    }

    pthread_mutex_unlock(&mutex_pedidos_bv);
    return PEDIDO_BV_RESERVADO;
}

static int retirar_pedido_pendente_bv(
    int id_pedido,
    PedidoPendenteBV *pedido_pendente_bv
) {
    pthread_mutex_lock(&mutex_pedidos_bv);

    for (int i = 0; i < MAX_PEDIDOS_PENDENTES_BV; i++) {
        if (pedidos_pendentes_bv[i].ativo &&
            pedidos_pendentes_bv[i].id_pedido == id_pedido) {
            *pedido_pendente_bv = pedidos_pendentes_bv[i];
            memset(&pedidos_pendentes_bv[i], 0, sizeof(pedidos_pendentes_bv[i]));
            pthread_mutex_unlock(&mutex_pedidos_bv);
            return 1;
        }
    }

    pthread_mutex_unlock(&mutex_pedidos_bv);
    return 0;
}

static void marcar_bv_inativa(void) {
    atomic_store(&bv_ativa, 0);
}

static int enviar_resposta(const PedidoInvestidor *pedido, const RespostaCorretora *resposta) {
    int fd_resposta = open(
        pedido->fifo_resposta,
        O_WRONLY | O_NONBLOCK
    );

    if (fd_resposta < 0) {
        if (errno == ENXIO || errno == ENOENT) {
            fprintf(
                stderr,
                "Corretora: investidor '%s' já encerrou antes da resposta.\n",
                pedido->id_investidor
            );
        } else {
            perror("Corretora: erro ao abrir FIFO privado do investidor");
        }
        return 0;
    }

    int flags = fcntl(fd_resposta, F_GETFL, 0);
    if (flags < 0 ||
        fcntl(fd_resposta, F_SETFL, flags & ~O_NONBLOCK) < 0) {
        perror("Corretora: erro ao configurar FIFO privado do investidor");
        close(fd_resposta);
        return 0;
    }

    int sucesso = escrever_todos(fd_resposta, resposta, sizeof(*resposta));
    close(fd_resposta);
    return sucesso;
}

static void preparar_resposta_base(
    const PedidoInvestidor *pedido,
    const char *id_corretora,
    RespostaCorretora *resposta
) {
    memset(resposta, 0, sizeof(*resposta));
    resposta->tipo = MSG_RESPOSTA_OK;
    copiar_texto(resposta->id_corretora, sizeof(resposta->id_corretora), id_corretora);
    copiar_texto(resposta->id_investidor, sizeof(resposta->id_investidor), pedido->id_investidor);
}

static void responder_erro_investidor(
    const PedidoInvestidor *pedido,
    const char *id_corretora,
    const char *mensagem
) {
    RespostaCorretora resposta;
    preparar_resposta_base(pedido, id_corretora, &resposta);
    resposta.tipo = MSG_RESPOSTA_ERRO;
    copiar_texto(resposta.mensagem, sizeof(resposta.mensagem), mensagem);

    if (!enviar_resposta(pedido, &resposta)) {
        fprintf(
            stderr,
            "Corretora: falha ao enviar resposta para '%s'.\n",
            pedido->id_investidor
        );
    }
}

static void processar_pedido_local(
    const PedidoInvestidor *pedido,
    const char *id_corretora
) {
    RespostaCorretora resposta;
    preparar_resposta_base(pedido, id_corretora, &resposta);

    switch (pedido->tipo) {
        case MSG_LOGIN_INVESTIDOR:
            if (!criar_ou_validar_carteira(pedido->id_investidor)) {
                resposta.tipo = MSG_RESPOSTA_ERRO;
                copiar_texto(resposta.mensagem, sizeof(resposta.mensagem),
                             "Limite máximo de investidores atingido na corretora.");
            } else {
                copiar_texto(resposta.mensagem, sizeof(resposta.mensagem),
                             "Login efetuado com sucesso. Carteira ativa.");
            }
            break;

        case MSG_CONSULTAR_CARTEIRA:
            if (!copiar_carteira(pedido->id_investidor, &resposta.dados.carteira)) {
                resposta.tipo = MSG_RESPOSTA_ERRO;
                copiar_texto(resposta.mensagem, sizeof(resposta.mensagem),
                             "Carteira do investidor não encontrada.");
            } else {
                copiar_texto(resposta.mensagem, sizeof(resposta.mensagem),
                             "Carteira consultada com sucesso.");
            }
            break;

        case MSG_CONSULTAR_ORDENS:
            if (!copiar_carteira(pedido->id_investidor, &resposta.dados.carteira)) {
                resposta.tipo = MSG_RESPOSTA_ERRO;
                copiar_texto(resposta.mensagem, sizeof(resposta.mensagem),
                             "Carteira do investidor não encontrada.");
            } else {
                copiar_texto(resposta.mensagem, sizeof(resposta.mensagem),
                             "Histórico de ordens e transações consultado com sucesso.");
            }
            break;

        case MSG_TERMINAR_SESSAO:
            printf("[Corretora] Investidor '%s' terminou a sessão.\n", pedido->id_investidor);
            copiar_texto(resposta.mensagem, sizeof(resposta.mensagem),
                         "Sessão encerrada de forma ordeira.");
            break;

        default:
            resposta.tipo = MSG_RESPOSTA_ERRO;
            copiar_texto(resposta.mensagem, sizeof(resposta.mensagem),
                         "Tipo de mensagem desconhecido.");
            break;
    }

    if (!enviar_resposta(pedido, &resposta)) {
        fprintf(
            stderr,
            "Corretora: falha ao enviar resposta para '%s'.\n",
            pedido->id_investidor
        );
    }
}

static void submeter_pedido_bv(
    const PedidoInvestidor *pedido,
    const char *id_corretora,
    int socket_bv,
    const char *log_corretora
) {
    if (pedido->tipo == MSG_EMITIR_ORDEM) {
        CarteiraInvestidor carteira;
        if (!copiar_carteira(pedido->id_investidor, &carteira)) {
            responder_erro_investidor(
                pedido,
                id_corretora,
                "Carteira do investidor não encontrada."
            );
            return;
        }
    }

    MensagemBolsaValores pedido_bv;
    memset(&pedido_bv, 0, sizeof(pedido_bv));
    pedido_bv.tipo = pedido->tipo;
    PedidoInvestidor pedido_guardado = *pedido;
    copiar_texto(
        pedido_bv.id_corretora,
        sizeof(pedido_bv.id_corretora),
        id_corretora
    );
    if (pedido->tipo == MSG_EMITIR_ORDEM) {
        copiar_texto(
            pedido_guardado.ordem.corretora,
            sizeof(pedido_guardado.ordem.corretora),
            id_corretora
        );
        copiar_texto(
            pedido_guardado.ordem.investidor,
            sizeof(pedido_guardado.ordem.investidor),
            pedido->id_investidor
        );
        pedido_bv.dados.ordem = pedido_guardado.ordem;
    }

    int id_pedido;
    int resultado_reserva = reservar_pedido_pendente_bv(
        &pedido_guardado,
        &id_pedido
    );
    if (resultado_reserva != PEDIDO_BV_RESERVADO) {
        const char *mensagem;
        if (resultado_reserva == PEDIDO_BV_TABELA_CHEIA) {
            mensagem = "Limite de pedidos à Bolsa de Valores atingido.";
        } else if (resultado_reserva == PEDIDO_BV_IDS_ESGOTADOS) {
            mensagem = "Não há mais identificadores de pedido disponíveis.";
        } else {
            mensagem = "Ligação à Bolsa de Valores perdida.";
        }
        responder_erro_investidor(pedido, id_corretora, mensagem);
        return;
    }
    pedido_bv.id_pedido = id_pedido;

    if (!escrever_todos(socket_bv, &pedido_bv, sizeof(pedido_bv))) {
        PedidoPendenteBV pedido_removido;
        int pedido_ainda_ativo =
            retirar_pedido_pendente_bv(id_pedido, &pedido_removido);
        marcar_bv_inativa();
        gravar_log(
            log_corretora,
            "Erro: falha ao enviar pedido à BV; ligação marcada como inativa."
        );
        if (pedido_ainda_ativo) {
            responder_erro_investidor(
                pedido,
                id_corretora,
                "Ligação à Bolsa de Valores perdida."
            );
        }
    }
}

static void responder_pedido_bv(
    MensagemBolsaValores *mensagem,
    const char *id_corretora,
    const char *log_corretora
) {
    PedidoPendenteBV pedido_pendente_bv;
    if (!retirar_pedido_pendente_bv(
            mensagem->id_pedido,
            &pedido_pendente_bv
        )) {
        if (mensagem->id_pedido != 0) {
            gravar_log(
                log_corretora,
                "Erro: resposta da BV sem pedido pendente correspondente."
            );
        }
        return;
    }

    terminar_strings_mensagem(mensagem, pedido_pendente_bv.pedido.tipo);

    RespostaCorretora resposta;
    preparar_resposta_base(&pedido_pendente_bv.pedido, id_corretora, &resposta);
    resposta.tipo = mensagem->tipo;
    copiar_texto(
        resposta.mensagem,
        sizeof(resposta.mensagem),
        mensagem->mensagem
    );

    if (pedido_pendente_bv.pedido.tipo == MSG_LISTAR_COTACOES &&
        mensagem->tipo == MSG_RESPOSTA_OK) {
        if (mensagem->num_elementos < 0 ||
            mensagem->num_elementos > MAX_EMPRESAS) {
            resposta.tipo = MSG_RESPOSTA_ERRO;
            copiar_texto(
                resposta.mensagem,
                sizeof(resposta.mensagem),
                "Resposta inválida da Bolsa de Valores."
            );
            gravar_log(
                log_corretora,
                "Erro: a BV devolveu um número inválido de cotações."
            );
        } else {
            resposta.num_elementos = mensagem->num_elementos;
            memcpy(
                resposta.dados.cotacoes,
                mensagem->dados.cotacoes,
                (size_t) mensagem->num_elementos * sizeof(Empresa)
            );
        }
    } else if (pedido_pendente_bv.pedido.tipo == MSG_EMITIR_ORDEM &&
               mensagem->tipo == MSG_RESPOSTA_OK) {
        if (mensagem->dados.ordem.id_ordem <= 0) {
            resposta.tipo = MSG_RESPOSTA_ERRO;
            copiar_texto(
                resposta.mensagem,
                sizeof(resposta.mensagem),
                "Resposta inválida da Bolsa de Valores: identificador de ordem inválido."
            );
            gravar_log(
                log_corretora,
                "Erro: resposta da BV contém um identificador de ordem inválido."
            );
        } else {
            pedido_pendente_bv.pedido.ordem.id_ordem =
                mensagem->dados.ordem.id_ordem;
            registar_ordem_pendente_local(
                pedido_pendente_bv.pedido.id_investidor,
                &pedido_pendente_bv.pedido.ordem,
                log_corretora
            );
        }
    }

    if (!enviar_resposta(&pedido_pendente_bv.pedido, &resposta)) {
        fprintf(
            stderr,
            "Corretora: falha ao enviar resposta para '%s'.\n",
            pedido_pendente_bv.pedido.id_investidor
        );
    }
}

static void responder_pedidos_bv_perdidos(
    const char *id_corretora,
    const char *log_corretora
) {
    PedidoInvestidor pedidos[MAX_PEDIDOS_PENDENTES_BV];
    int num_pedidos = 0;

    pthread_mutex_lock(&mutex_pedidos_bv);
    int encerramento_local = !atomic_load(&em_execucao);
    atomic_store(&bv_ativa, 0);
    if (!encerramento_local) {
        atomic_store(&em_execucao, 0);
    }
    for (int i = 0; i < MAX_PEDIDOS_PENDENTES_BV; i++) {
        if (pedidos_pendentes_bv[i].ativo) {
            pedidos[num_pedidos++] = pedidos_pendentes_bv[i].pedido;
            memset(
                &pedidos_pendentes_bv[i],
                0,
                sizeof(pedidos_pendentes_bv[i])
            );
        }
    }
    pthread_mutex_unlock(&mutex_pedidos_bv);

    const char *mensagem_erro;
    if (encerramento_local) {
        gravar_log(
            log_corretora,
            "Canal TCP com a Bolsa de Valores encerrado localmente."
        );
        mensagem_erro = "Corretora em encerramento.";
    } else {
        printf("[Corretora] A Bolsa de Valores encerrou a ligação. A terminar...\n");
        gravar_log(log_corretora, "Ligação encerrada pela Bolsa de Valores.");
        mensagem_erro = "Ligação à Bolsa de Valores perdida.";
    }
    for (int i = 0; i < num_pedidos; i++) {
        responder_erro_investidor(
            &pedidos[i],
            id_corretora,
            mensagem_erro
        );
    }
}

typedef struct {
    int socket_bv;
    const char *id_corretora;
    const char *log_corretora;
} ArgumentosRecetoraBV;

static void *receber_mensagens_bv(void *argumento) {
    const ArgumentosRecetoraBV *argumentos = argumento;
    MensagemBolsaValores mensagem;

    while (ler_todos(
        argumentos->socket_bv,
        &mensagem,
        sizeof(mensagem)
    )) {
        if (mensagem.tipo == MSG_NOTIFICACAO_TRANSACAO) {
            terminar_strings_mensagem(&mensagem, MSG_INVALIDA);
            registar_notificacao_bv(&mensagem, argumentos->log_corretora);
        } else if (mensagem.tipo == MSG_RESPOSTA_OK ||
                   mensagem.tipo == MSG_RESPOSTA_ERRO) {
            responder_pedido_bv(
                &mensagem,
                argumentos->id_corretora,
                argumentos->log_corretora
            );
        } else {
            gravar_log(
                argumentos->log_corretora,
                "Erro: tipo de mensagem inesperado recebido da BV."
            );
        }
    }

    responder_pedidos_bv_perdidos(
        argumentos->id_corretora,
        argumentos->log_corretora
    );
    return NULL;
}

static void destruir_mutexes_corretora(void) {
    pthread_mutex_destroy(&mutex_pedidos_bv);
    pthread_mutex_destroy(&lista_carteiras.mutex);
}

int main(int argc, char *argv[]) {
    if (argc < 2 || argc > 3) {
        fprintf(stderr, "Uso correto: %s <id_corretora> [ip_bv]\n", argv[0]);
        return EXIT_FAILURE;
    }

    configurar_sinais();

    char id_corretora[MAX_NOME];
    const char *ip_bv = (argc == 3) ? argv[2] : IP_BV;

    if (!copiar_texto(id_corretora, sizeof(id_corretora), argv[1])) {
        fprintf(stderr, "Erro: identificador da corretora demasiado comprido.\n");
        return EXIT_FAILURE;
    }
    if (!identificador_valido(id_corretora)) {
        fprintf(stderr, "Erro: identificador da corretora inválido.\n");
        return EXIT_FAILURE;
    }

    char log_corretora[128];
    int tamanho = snprintf(log_corretora, sizeof(log_corretora), "eventos_corretora_%s.txt", id_corretora);
    if (tamanho < 0 || (size_t) tamanho >= sizeof(log_corretora)) {
        fprintf(stderr, "Erro: nome do ficheiro de log demasiado comprido.\n");
        return EXIT_FAILURE;
    }

    char mensagem_log[200];
    snprintf(mensagem_log, sizeof(mensagem_log), "=== ARRANQUE DA CORRETORA: %s ===", id_corretora);
    gravar_log(log_corretora, mensagem_log);

    inicializar_corretora();

    // 1. Estabelecer ligação TCP e registar na Bolsa de Valores (Secção 3.2.3)
    int socket_bv = ligar_bolsa_valores(id_corretora, ip_bv, log_corretora);
    if (socket_bv < 0) {
        fprintf(stderr, "Erro: não foi possível concluir o registo na Bolsa de Valores.\n");
        destruir_mutexes_corretora();
        return EXIT_FAILURE;
    }

    // 2. Criar e abrir o FIFO público de forma segura
    char fifo_publico[MAX_PATH];
    tamanho = snprintf(fifo_publico, sizeof(fifo_publico), "%s%s", FIFO_CORRETORA_PREFIX, id_corretora);
    if (tamanho < 0 || (size_t) tamanho >= sizeof(fifo_publico)) {
        fprintf(stderr, "Erro: caminho do FIFO público demasiado longo.\n");
        close(socket_bv);
        destruir_mutexes_corretora();
        return EXIT_FAILURE;
    }

    if (!criar_fifo_publico_seguro(fifo_publico)) {
        gravar_log(log_corretora, "Erro: não foi possível criar o FIFO público.");
        close(socket_bv);
        destruir_mutexes_corretora();
        return EXIT_FAILURE;
    }

    // O_RDWR mantém o FIFO sempre aberto para leitura/escrita, evitando EOFs falsos e ENXIO
    int fd_fifo = open(fifo_publico, O_RDWR);
    if (fd_fifo < 0) {
        perror("Corretora: erro ao abrir FIFO público");
        unlink(fifo_publico);
        close(socket_bv);
        destruir_mutexes_corretora();
        return EXIT_FAILURE;
    }

    printf("Corretora '%s' online.\nA aguardar investidores em: %s\n", id_corretora, fifo_publico);
    snprintf(mensagem_log, sizeof(mensagem_log), "FIFO público ativo: %s", fifo_publico);
    gravar_log(log_corretora, mensagem_log);

    ArgumentosRecetoraBV argumentos_recetora = {
        .socket_bv = socket_bv,
        .id_corretora = id_corretora,
        .log_corretora = log_corretora
    };
    pthread_t thread_recetora_bv;
    int resultado_thread = pthread_create(
        &thread_recetora_bv,
        NULL,
        receber_mensagens_bv,
        &argumentos_recetora
    );
    if (resultado_thread != 0) {
        fprintf(
            stderr,
            "Erro ao criar a thread recetora da BV: %s.\n",
            strerror(resultado_thread)
        );
        close(fd_fifo);
        unlink(fifo_publico);
        close(socket_bv);
        destruir_mutexes_corretora();
        return EXIT_FAILURE;
    }

    // A thread principal lê o FIFO e é a única escritora no socket da BV.
    struct pollfd descritor_fifo = {
        .fd = fd_fifo,
        .events = POLLIN,
        .revents = 0
    };

    while (atomic_load(&em_execucao) && atomic_load(&bv_ativa)) {
        int prontos = poll(&descritor_fifo, 1, 500);
        if (prontos < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("Corretora: erro no poll");
            break;
        }
        if (prontos == 0) {
            continue;
        }

        if (descritor_fifo.revents & POLLIN) {
            PedidoInvestidor pedido;
            memset(&pedido, 0, sizeof(pedido));

            if (!ler_todos(fd_fifo, &pedido, sizeof(pedido))) {
                gravar_log(log_corretora, "Erro ao ler um pedido do FIFO público.");
                continue;
            }
            terminar_strings_pedido(&pedido);

            printf("[Corretora] Pedido tipo %d recebido de '%s'.\n",
                   pedido.tipo, pedido.id_investidor);

            snprintf(mensagem_log, sizeof(mensagem_log),
                     "Pedido tipo %d recebido do investidor '%s'.",
                     pedido.tipo, pedido.id_investidor);
            gravar_log(log_corretora, mensagem_log);

            if (pedido.tipo == MSG_LISTAR_COTACOES ||
                pedido.tipo == MSG_EMITIR_ORDEM) {
                submeter_pedido_bv(
                    &pedido,
                    id_corretora,
                    socket_bv,
                    log_corretora
                );
            } else {
                processar_pedido_local(
                    &pedido,
                    id_corretora
                );
            }
        }

        if (descritor_fifo.revents & (POLLERR | POLLHUP | POLLNVAL)) {
            gravar_log(log_corretora, "Erro: estado inválido no FIFO público.");
            break;
        }
    }

    if (atomic_load(&bv_ativa)) {
        atomic_store(&em_execucao, 0);
    }

    // Termina o atendimento da BV antes de fechar os recursos partilhados.
    MensagemBolsaValores despedida;
    memset(&despedida, 0, sizeof(despedida));
    despedida.tipo = MSG_TERMINAR_SESSAO;
    copiar_texto(despedida.id_corretora, sizeof(despedida.id_corretora), id_corretora);
    if (atomic_load(&bv_ativa) &&
        !escrever_todos(socket_bv, &despedida, sizeof(despedida))) {
        gravar_log(log_corretora, "Erro ao enviar o encerramento de sessão à BV.");
    }

    shutdown(socket_bv, SHUT_RDWR);
    int resultado_join = pthread_join(thread_recetora_bv, NULL);
    if (resultado_join != 0) {
        fprintf(
            stderr,
            "Erro ao aguardar a thread recetora da BV: %s.\n",
            strerror(resultado_join)
        );
    }

    close(fd_fifo);
    unlink(fifo_publico);
    close(socket_bv);
    gravar_log(log_corretora, "=== ENCERRAMENTO DA CORRETORA ===");
    destruir_mutexes_corretora();

    printf("Corretora '%s' encerrada de forma limpa.\n", id_corretora);
    return EXIT_SUCCESS;
}