#include "bolsa.h"
#include "comunicacao.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static TabelaCotacoes mercado;
static BufferOrdensPendentes buffer_ordens;
/* Privada à Tarefa de Matching: inicializada antes do pthread_create e libertada após pthread_join na main. */
static OrdensNaoResolvidasEmpresa ordens_empresa[MAX_EMPRESAS];
static DescritorCorretora corretoras[MAX_CORRETORAS];

static pthread_mutex_t mutex_corretoras = PTHREAD_MUTEX_INITIALIZER;
_Static_assert(
    ATOMIC_INT_LOCK_FREE == 2 && sizeof(sig_atomic_t) == sizeof(int),
    "em_execucao tem de usar atomics int lock-free compatíveis com sig_atomic_t."
);
static _Atomic sig_atomic_t em_execucao = 1;
static int socket_servidor = -1;
static int proximo_id_ordem = 1;

static void libertar_ordens_dinamicas(void) {
    for (int i = 0; i < MAX_EMPRESAS; i++) {
        free(ordens_empresa[i].compras);
        free(ordens_empresa[i].vendas);
        ordens_empresa[i].compras = NULL;
        ordens_empresa[i].vendas = NULL;
        ordens_empresa[i].num_compras = 0;
        ordens_empresa[i].num_vendas = 0;
        ordens_empresa[i].cap_compras = 0;
        ordens_empresa[i].cap_vendas = 0;
    }
}

static int inserir_ordem_ordenada(
    int indice_empresa,
    const OrdemServidor *ordem_servidor
) {
    if (indice_empresa < 0 || indice_empresa >= MAX_EMPRESAS ||
        ordem_servidor == NULL ||
        (ordem_servidor->ordem.tipo != 'C' &&
         ordem_servidor->ordem.tipo != 'V')) {
        return 0;
    }

    OrdensNaoResolvidasEmpresa *livro = &ordens_empresa[indice_empresa];
    OrdemServidor **ordens;
    int *quantidade;
    int *capacidade;
    int posicao = 0;

    if (ordem_servidor->ordem.tipo == 'C') {
        ordens = &livro->compras;
        quantidade = &livro->num_compras;
        capacidade = &livro->cap_compras;
        while (posicao < *quantidade &&
               (*ordens)[posicao].ordem.preco >=
                   ordem_servidor->ordem.preco) {
            posicao++;
        }
    } else {
        ordens = &livro->vendas;
        quantidade = &livro->num_vendas;
        capacidade = &livro->cap_vendas;
        while (posicao < *quantidade &&
               (*ordens)[posicao].ordem.preco <=
                   ordem_servidor->ordem.preco) {
            posicao++;
        }
    }

    if (*quantidade == *capacidade) {
        if (*capacidade > INT_MAX / 2) {
            return 0;
        }
        int nova_capacidade = *capacidade == 0 ? 8 : *capacidade * 2;
        if ((size_t) nova_capacidade > SIZE_MAX / sizeof(**ordens)) {
            return 0;
        }

        OrdemServidor *novas_ordens = realloc(
            *ordens,
            (size_t) nova_capacidade * sizeof(**ordens)
        );
        if (novas_ordens == NULL) {
            return 0;
        }
        *ordens = novas_ordens;
        *capacidade = nova_capacidade;
    }

    memmove(
        *ordens + posicao + 1,
        *ordens + posicao,
        (size_t) (*quantidade - posicao) * sizeof(**ordens)
    );
    (*ordens)[posicao] = *ordem_servidor;
    (*quantidade)++;
    return 1;
}

static void destruir_sincronizacao_servidor(void) {
    pthread_cond_destroy(&buffer_ordens.cond_nao_cheio);
    pthread_cond_destroy(&buffer_ordens.cond_nao_vazio);
    pthread_mutex_destroy(&buffer_ordens.mutex);
    pthread_mutex_destroy(&mutex_corretoras);
    pthread_rwlock_destroy(&mercado.lock);
}

static void terminar_strings_mensagem(MensagemBolsaValores *mensagem) {
    mensagem->id_corretora[MAX_NOME - 1] = '\0';

    if (mensagem->tipo == MSG_EMITIR_ORDEM) {
        mensagem->dados.ordem.corretora[MAX_NOME - 1] = '\0';
        mensagem->dados.ordem.investidor[MAX_NOME - 1] = '\0';
        mensagem->dados.ordem.nome_empresa[MAX_NOME - 1] = '\0';
    }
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
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
}

static int enviar_mensagem(int fd, const MensagemBolsaValores *mensagem) {
    return escrever_todos(fd, mensagem, sizeof(*mensagem));
}

static void preparar_resposta(
    const MensagemBolsaValores *pedido,
    MensagemBolsaValores *resposta
) {
    memset(resposta, 0, sizeof(*resposta));
    resposta->tipo = MSG_RESPOSTA_OK;
    resposta->id_pedido = pedido->id_pedido;
    copiar_texto(
        resposta->id_corretora,
        sizeof(resposta->id_corretora),
        pedido->id_corretora
    );
}

static int inicializar_estado(
    const char *ficheiro_empresas,
    const char *log_servidor
) {
    memset(&mercado, 0, sizeof(mercado));
    memset(&buffer_ordens, 0, sizeof(buffer_ordens));
    memset(ordens_empresa, 0, sizeof(ordens_empresa));
    memset(corretoras, 0, sizeof(corretoras));

    for (int i = 0; i < MAX_CORRETORAS; i++) {
        corretoras[i].fd_socket = -1;
        corretoras[i].fd_pipe[0] = -1;
        corretoras[i].fd_pipe[1] = -1;
    }

    if (pthread_rwlock_init(&mercado.lock, NULL) != 0) {
        gravar_log(log_servidor, "Erro crítico: falha ao inicializar estruturas de sincronização.");
        return 0;
    }
    if (pthread_mutex_init(&buffer_ordens.mutex, NULL) != 0) {
        pthread_rwlock_destroy(&mercado.lock);
        gravar_log(log_servidor, "Erro crítico: falha ao inicializar estruturas de sincronização.");
        return 0;
    }
    if (pthread_cond_init(&buffer_ordens.cond_nao_cheio, NULL) != 0) {
        pthread_mutex_destroy(&buffer_ordens.mutex);
        pthread_rwlock_destroy(&mercado.lock);
        gravar_log(log_servidor, "Erro crítico: falha ao inicializar estruturas de sincronização.");
        return 0;
    }
    if (pthread_cond_init(&buffer_ordens.cond_nao_vazio, NULL) != 0) {
        pthread_cond_destroy(&buffer_ordens.cond_nao_cheio);
        pthread_mutex_destroy(&buffer_ordens.mutex);
        pthread_rwlock_destroy(&mercado.lock);
        gravar_log(log_servidor, "Erro crítico: falha ao inicializar estruturas de sincronização.");
        return 0;
    }

    if (!carregar_empresas(
            ficheiro_empresas,
            mercado.empresas,
            &mercado.num_empresas,
            log_servidor
        )) {
        destruir_sincronizacao_servidor();
        return 0;
    }

    for (int i = 0; i < mercado.num_empresas; i++) {
        copiar_texto(
            ordens_empresa[i].nome_empresa,
            sizeof(ordens_empresa[i].nome_empresa),
            mercado.empresas[i].nome
        );

        if (mercado.empresas[i].acoes_disponiveis > 0) {
            OrdemServidor oferta_inicial;
            memset(&oferta_inicial, 0, sizeof(oferta_inicial));
            oferta_inicial.ordem.tipo = 'V';
            oferta_inicial.ordem.id_ordem = 0;
            copiar_texto(
                oferta_inicial.ordem.corretora,
                sizeof(oferta_inicial.ordem.corretora),
                "BV"
            );
            copiar_texto(
                oferta_inicial.ordem.investidor,
                sizeof(oferta_inicial.ordem.investidor),
                "BV"
            );
            copiar_texto(
                oferta_inicial.ordem.nome_empresa,
                sizeof(oferta_inicial.ordem.nome_empresa),
                mercado.empresas[i].nome
            );
            oferta_inicial.ordem.quantidade =
                mercado.empresas[i].acoes_disponiveis;
            oferta_inicial.ordem.preco =
                mercado.empresas[i].valor_nominal;
            oferta_inicial.id_sessao = 0;

            if (!inserir_ordem_ordenada(i, &oferta_inicial)) {
                gravar_log(
                    log_servidor,
                    "Erro: falha ao alocar a oferta inicial do mercado primário."
                );
                libertar_ordens_dinamicas();
                destruir_sincronizacao_servidor();
                return 0;
            }
        }
    }

    return 1;
}

static int criar_socket_servidor(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("Servidor: erro ao criar socket");
        return -1;
    }

    int reutilizar = 1;
    if (setsockopt(
            fd,
            SOL_SOCKET,
            SO_REUSEADDR,
            &reutilizar,
            sizeof(reutilizar)
        ) < 0) {
        perror("Servidor: erro em setsockopt");
        close(fd);
        return -1;
    }

    struct sockaddr_in endereco;
    memset(&endereco, 0, sizeof(endereco));
    endereco.sin_family = AF_INET;
    endereco.sin_addr.s_addr = htonl(INADDR_ANY);
    endereco.sin_port = htons(PORTA_BV);

    if (bind(fd, (struct sockaddr *)&endereco, sizeof(endereco)) < 0) {
        perror("Servidor: erro em bind");
        close(fd);
        return -1;
    }

    if (listen(fd, MAX_CORRETORAS) < 0) {
        perror("Servidor: erro em listen");
        close(fd);
        return -1;
    }

    return fd;
}

static int encontrar_corretora_por_id(const char *id_corretora) {
    for (int i = 0; i < MAX_CORRETORAS; i++) {
        if (corretoras[i].ativa &&
            strcmp(corretoras[i].id_corretora, id_corretora) == 0) {
            return i;
        }
    }

    return -1;
}

static void recolher_corretoras_terminadas(void) {
    for (int i = 0; i < MAX_CORRETORAS; i++) {
        pthread_t thread;
        int precisa_join = 0;

        pthread_mutex_lock(&mutex_corretoras);
        if (!corretoras[i].ativa && corretoras[i].thread_criada) {
            thread = corretoras[i].thread;
            corretoras[i].thread_criada = 0;
            precisa_join = 1;
        }
        pthread_mutex_unlock(&mutex_corretoras);

        if (precisa_join) {
            pthread_join(thread, NULL);
        }
    }
}

static int tornar_nao_bloqueante(int fd) {
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0) {
        return 0;
    }

    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

static int reservar_corretora(
    int fd_socket,
    const char *id_corretora
) {
    static uint64_t proximo_id_sessao = 1;

    recolher_corretoras_terminadas();
    pthread_mutex_lock(&mutex_corretoras);

    if (encontrar_corretora_por_id(id_corretora) >= 0) {
        pthread_mutex_unlock(&mutex_corretoras);
        return -2;
    }

    int indice_livre = -1;
    for (int i = 0; i < MAX_CORRETORAS; i++) {
        if (!corretoras[i].ativa && !corretoras[i].thread_criada) {
            indice_livre = i;
            break;
        }
    }

    if (indice_livre < 0) {
        pthread_mutex_unlock(&mutex_corretoras);
        return -1;
    }

    if (proximo_id_sessao == 0) {
        pthread_mutex_unlock(&mutex_corretoras);
        return -3;
    }

    int fd_pipe[2];
    if (pipe(fd_pipe) < 0) {
        pthread_mutex_unlock(&mutex_corretoras);
        perror("Servidor: erro ao criar pipe da corretora");
        return -3;
    }

    if (!tornar_nao_bloqueante(fd_pipe[0]) ||
        !tornar_nao_bloqueante(fd_pipe[1])) {
        int erro = errno;
        close(fd_pipe[0]);
        close(fd_pipe[1]);
        pthread_mutex_unlock(&mutex_corretoras);
        errno = erro;
        perror("Servidor: erro ao configurar pipe da corretora");
        return -3;
    }

    DescritorCorretora *corretora = &corretoras[indice_livre];
    memset(corretora, 0, sizeof(*corretora));
    copiar_texto(
        corretora->id_corretora,
        sizeof(corretora->id_corretora),
        id_corretora
    );
    corretora->id_sessao = proximo_id_sessao;
    if (proximo_id_sessao == UINT64_MAX) {
        proximo_id_sessao = 0;
    } else {
        proximo_id_sessao++;
    }
    corretora->fd_socket = fd_socket;
    corretora->fd_pipe[0] = fd_pipe[0];
    corretora->fd_pipe[1] = fd_pipe[1];
    corretora->ativa = 1;

    pthread_mutex_unlock(&mutex_corretoras);
    return indice_livre;
}

static void libertar_corretora(DescritorCorretora *corretora) {
    int fd_pipe_ler;
    int fd_socket;

    pthread_mutex_lock(&mutex_corretoras);
    corretora->ativa = 0;
    corretora->id_sessao = 0;
    if (corretora->fd_pipe[1] >= 0) {
        close(corretora->fd_pipe[1]);
        corretora->fd_pipe[1] = -1;
    }
    fd_pipe_ler = corretora->fd_pipe[0];
    corretora->fd_pipe[0] = -1;
    fd_socket = corretora->fd_socket;
    corretora->fd_socket = -1;
    pthread_mutex_unlock(&mutex_corretoras);

    if (fd_pipe_ler >= 0) {
        close(fd_pipe_ler);
    }
    if (fd_socket >= 0) {
        shutdown(fd_socket, SHUT_RDWR);
        close(fd_socket);
    }
}

static int sinalizar_corretora_locked(DescritorCorretora *corretora) {
    if (corretora->despertar_pendente) {
        return 1;
    }
    if (corretora->fd_pipe[1] < 0) {
        return 0;
    }

    const char byte = 1;
    ssize_t resultado;
    do {
        resultado = write(corretora->fd_pipe[1], &byte, sizeof(byte));
    } while (resultado < 0 && errno == EINTR);

    if (resultado == (ssize_t) sizeof(byte) ||
        (resultado < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))) {
        corretora->despertar_pendente = 1;
        return 1;
    }

    return 0;
}

static void enfileirar_notificacao_corretora(
    const char *id_corretora,
    uint64_t id_sessao,
    const NotificacaoOrdemCV *notif
) {
    if (id_corretora == NULL || notif == NULL) {
        return;
    }

    char mensagem_log[256];
    int deve_gravar_log = 0;
    pthread_mutex_lock(&mutex_corretoras);
    int indice = encontrar_corretora_por_id(id_corretora);
    if (indice < 0 || !corretoras[indice].ativa ||
        corretoras[indice].id_sessao != id_sessao) {
        pthread_mutex_unlock(&mutex_corretoras);
        snprintf(
            mensagem_log,
            sizeof(mensagem_log),
            "Notificação da ordem #%d descartada: sessão da corretora '%.*s' já não está ativa.",
            notif->id_ordem,
            MAX_NOME - 1,
            id_corretora
        );
        gravar_log("eventos_servidor.txt", mensagem_log);
        return;
    }

    DescritorCorretora *corretora = &corretoras[indice];
    if (corretora->num_notificacoes == MAX_NOTIFICACOES_CORRETORA) {
        corretora->ativa = 0;
        if (corretora->fd_socket >= 0) {
            shutdown(corretora->fd_socket, SHUT_RDWR);
        }
        if (!sinalizar_corretora_locked(corretora)) {
            snprintf(
                mensagem_log,
                sizeof(mensagem_log),
                "Corretora '%.*s' inativada: fila cheia e falha ao despertar.",
                MAX_NOME - 1,
                id_corretora
            );
        } else {
            snprintf(
                mensagem_log,
                sizeof(mensagem_log),
                "Corretora '%.*s' inativada: fila de notificações cheia.",
                MAX_NOME - 1,
                id_corretora
            );
        }
        deve_gravar_log = 1;
    } else {
        corretora->fila_notificacoes[corretora->notificacao_in] = *notif;
        corretora->notificacao_in =
            (corretora->notificacao_in + 1) % MAX_NOTIFICACOES_CORRETORA;
        corretora->num_notificacoes++;

        if (!sinalizar_corretora_locked(corretora)) {
            corretora->ativa = 0;
            if (corretora->fd_socket >= 0) {
                shutdown(corretora->fd_socket, SHUT_RDWR);
            }
            snprintf(
                mensagem_log,
                sizeof(mensagem_log),
                "Corretora '%.*s' inativada: falha ao sinalizar notificações.",
                MAX_NOME - 1,
                id_corretora
            );
            deve_gravar_log = 1;
        }
    }
    pthread_mutex_unlock(&mutex_corretoras);

    if (deve_gravar_log) {
        gravar_log("eventos_servidor.txt", mensagem_log);
    }
}

static int encontrar_empresa(const char *nome_empresa) {
    for (int i = 0; i < mercado.num_empresas; i++) {
        if (strcmp(mercado.empresas[i].nome, nome_empresa) == 0) {
            return i;
        }
    }

    return -1;
}

static int inserir_ordem_buffer(
    const OrdemCV *ordem,
    uint64_t id_sessao,
    OrdemCV *ordem_aceite
) {
    pthread_mutex_lock(&buffer_ordens.mutex);

    while (buffer_ordens.count == MAX_ORDENS_BUFFER &&
           atomic_load(&em_execucao)) {
        pthread_cond_wait(&buffer_ordens.cond_nao_cheio, &buffer_ordens.mutex);
    }

    if (!atomic_load(&em_execucao)) {
        pthread_mutex_unlock(&buffer_ordens.mutex);
        return 0;
    }

    if (proximo_id_ordem <= 0) {
        pthread_mutex_unlock(&buffer_ordens.mutex);
        return -1;
    }

    OrdemServidor ordem_com_sessao = {
        .ordem = *ordem,
        .id_sessao = id_sessao
    };
    ordem_com_sessao.ordem.id_ordem = proximo_id_ordem;
    if (proximo_id_ordem == INT_MAX) {
        proximo_id_ordem = 0;
    } else {
        proximo_id_ordem++;
    }

    buffer_ordens.buffer[buffer_ordens.in] = ordem_com_sessao;
    buffer_ordens.in = (buffer_ordens.in + 1) % MAX_ORDENS_BUFFER;
    buffer_ordens.count++;
    *ordem_aceite = ordem_com_sessao.ordem;
    pthread_cond_signal(&buffer_ordens.cond_nao_vazio);
    pthread_mutex_unlock(&buffer_ordens.mutex);
    return 1;
}

static int inserir_cancelamento_corretora_buffer(
    const char *id_corretora,
    uint64_t id_sessao
) {
    OrdemServidor cancelamento;
    memset(&cancelamento, 0, sizeof(cancelamento));
    cancelamento.ordem.tipo = 'X';
    copiar_texto(
        cancelamento.ordem.corretora,
        sizeof(cancelamento.ordem.corretora),
        id_corretora
    );
    cancelamento.id_sessao = id_sessao;

    pthread_mutex_lock(&buffer_ordens.mutex);
    while (buffer_ordens.count == MAX_ORDENS_BUFFER &&
           atomic_load(&em_execucao)) {
        pthread_cond_wait(&buffer_ordens.cond_nao_cheio, &buffer_ordens.mutex);
    }

    if (!atomic_load(&em_execucao)) {
        pthread_mutex_unlock(&buffer_ordens.mutex);
        return 0;
    }

    buffer_ordens.buffer[buffer_ordens.in] = cancelamento;
    buffer_ordens.in = (buffer_ordens.in + 1) % MAX_ORDENS_BUFFER;
    buffer_ordens.count++;
    pthread_cond_signal(&buffer_ordens.cond_nao_vazio);
    pthread_mutex_unlock(&buffer_ordens.mutex);
    return 1;
}

static void remover_topo_ordens(OrdemServidor ordens[], int *quantidade) {
    if (*quantidade > 1) {
        memmove(
            ordens,
            ordens + 1,
            (size_t) (*quantidade - 1) * sizeof(*ordens)
        );
    }
    (*quantidade)--;
}

static void cancelar_ordens_corretora(
    const char *id_corretora,
    uint64_t id_sessao
) {
    int canceladas = 0;

    for (int i = 0; i < mercado.num_empresas; i++) {
        OrdensNaoResolvidasEmpresa *livro = &ordens_empresa[i];
        OrdemServidor *listas[] = {livro->compras, livro->vendas};
        int *quantidades[] = {&livro->num_compras, &livro->num_vendas};

        for (int lista = 0; lista < 2; lista++) {
            int posicao = 0;
            while (posicao < *quantidades[lista]) {
                OrdemServidor *ordem = &listas[lista][posicao];
                if (ordem->ordem.id_ordem != 0 &&
                    ordem->id_sessao == id_sessao &&
                    strcmp(ordem->ordem.corretora, id_corretora) == 0) {
                    if (posicao + 1 < *quantidades[lista]) {
                        memmove(
                            ordem,
                            ordem + 1,
                            (size_t) (*quantidades[lista] - posicao - 1) *
                                sizeof(*ordem)
                        );
                    }
                    (*quantidades[lista])--;
                    canceladas++;
                } else {
                    posicao++;
                }
            }
        }
    }

    char mensagem_log[192];
    snprintf(
        mensagem_log,
        sizeof(mensagem_log),
        "Cancelamento por desconexão: %d ordens órfãs removidas da corretora '%.*s'.",
        canceladas,
        MAX_NOME - 1,
        id_corretora
    );
    gravar_log("eventos_servidor.txt", mensagem_log);
}

static void processar_ordem_matching(
    const OrdemServidor *ordem_recebida
) {
    const OrdemCV *dados_ordem = &ordem_recebida->ordem;
    if (dados_ordem->tipo == 'X') {
        cancelar_ordens_corretora(
            dados_ordem->corretora,
            ordem_recebida->id_sessao
        );
        return;
    }

    pthread_rwlock_rdlock(&mercado.lock);
    int indice = encontrar_empresa(dados_ordem->nome_empresa);
    pthread_rwlock_unlock(&mercado.lock);

    if (indice < 0) {
        gravar_log(
            "eventos_servidor.txt",
            "Erro: ordem recebida pelo matching refere uma empresa inexistente."
        );
        return;
    }

    if (dados_ordem->tipo != 'C' && dados_ordem->tipo != 'V') {
        gravar_log(
            "eventos_servidor.txt",
            "Erro: tipo de ordem desconhecido recebido pelo matching."
        );
        return;
    }

    OrdensNaoResolvidasEmpresa *livro = &ordens_empresa[indice];
    OrdemServidor ordem = *ordem_recebida;

    while (ordem.ordem.quantidade > 0) {
        OrdemServidor *compra;
        OrdemServidor *venda;
        if (ordem.ordem.tipo == 'C') {
            if (livro->num_vendas == 0 ||
                ordem.ordem.preco < livro->vendas[0].ordem.preco) {
                break;
            }
            compra = &ordem;
            venda = &livro->vendas[0];
        } else {
            if (livro->num_compras == 0 ||
                livro->compras[0].ordem.preco < ordem.ordem.preco) {
                break;
            }
            compra = &livro->compras[0];
            venda = &ordem;
        }

        OrdemServidor compra_negociada = *compra;
        OrdemServidor venda_negociada = *venda;
        int qtd_negociada =
            compra->ordem.quantidade < venda->ordem.quantidade
                ? compra->ordem.quantidade
                : venda->ordem.quantidade;
        float preco_definitivo = (float) (
            ((double) compra->ordem.preco + (double) venda->ordem.preco) /
            2.0
        );

        compra->ordem.quantidade -= qtd_negociada;
        venda->ordem.quantidade -= qtd_negociada;

        if (ordem.ordem.tipo == 'C' &&
            livro->vendas[0].ordem.quantidade == 0) {
            remover_topo_ordens(livro->vendas, &livro->num_vendas);
        } else if (ordem.ordem.tipo == 'V' &&
                   livro->compras[0].ordem.quantidade == 0) {
            remover_topo_ordens(livro->compras, &livro->num_compras);
        }

        float nova_cotacao;
        int acoes_restantes = -1;
        pthread_rwlock_wrlock(&mercado.lock);
        mercado.empresas[indice].ultima_cotacao = preco_definitivo;
        if (venda_negociada.ordem.id_ordem == 0) {
            mercado.empresas[indice].acoes_disponiveis -= qtd_negociada;
            acoes_restantes = mercado.empresas[indice].acoes_disponiveis;
        }
        nova_cotacao = mercado.empresas[indice].ultima_cotacao;
        pthread_rwlock_unlock(&mercado.lock);

        NotificacaoOrdemCV notificacao_compra;
        memset(&notificacao_compra, 0, sizeof(notificacao_compra));
        notificacao_compra.id_ordem = compra_negociada.ordem.id_ordem;
        notificacao_compra.tipo = 'C';
        copiar_texto(
            notificacao_compra.corretora,
            sizeof(notificacao_compra.corretora),
            compra_negociada.ordem.corretora
        );
        copiar_texto(
            notificacao_compra.investidor,
            sizeof(notificacao_compra.investidor),
            compra_negociada.ordem.investidor
        );
        copiar_texto(
            notificacao_compra.nome_empresa,
            sizeof(notificacao_compra.nome_empresa),
            compra_negociada.ordem.nome_empresa
        );
        notificacao_compra.quantidade = qtd_negociada;
        notificacao_compra.preco_definitivo = preco_definitivo;
        enfileirar_notificacao_corretora(
            compra_negociada.ordem.corretora,
            compra_negociada.id_sessao,
            &notificacao_compra
        );

        if (venda_negociada.ordem.id_ordem != 0) {
            NotificacaoOrdemCV notificacao_venda;
            memset(&notificacao_venda, 0, sizeof(notificacao_venda));
            notificacao_venda.id_ordem = venda_negociada.ordem.id_ordem;
            notificacao_venda.tipo = 'V';
            copiar_texto(
                notificacao_venda.corretora,
                sizeof(notificacao_venda.corretora),
                venda_negociada.ordem.corretora
            );
            copiar_texto(
                notificacao_venda.investidor,
                sizeof(notificacao_venda.investidor),
                venda_negociada.ordem.investidor
            );
            copiar_texto(
                notificacao_venda.nome_empresa,
                sizeof(notificacao_venda.nome_empresa),
                venda_negociada.ordem.nome_empresa
            );
            notificacao_venda.quantidade = qtd_negociada;
            notificacao_venda.preco_definitivo = preco_definitivo;
            enfileirar_notificacao_corretora(
                venda_negociada.ordem.corretora,
                venda_negociada.id_sessao,
                &notificacao_venda
            );
        }

        char comprador[2 * MAX_NOME + 24];
        char vendedor[2 * MAX_NOME + 24];
        snprintf(
            comprador,
            sizeof(comprador),
            "%.*s/%.*s#%d",
            MAX_NOME - 1,
            compra_negociada.ordem.corretora,
            MAX_NOME - 1,
            compra_negociada.ordem.investidor,
            compra_negociada.ordem.id_ordem
        );
        if (venda_negociada.ordem.id_ordem == 0) {
            copiar_texto(vendedor, sizeof(vendedor), "BV");
        } else {
            snprintf(
                vendedor,
                sizeof(vendedor),
                "%.*s/%.*s#%d",
                MAX_NOME - 1,
                venda_negociada.ordem.corretora,
                MAX_NOME - 1,
                venda_negociada.ordem.investidor,
                venda_negociada.ordem.id_ordem
            );
        }

        char mensagem_log[384];
        if (venda_negociada.ordem.id_ordem == 0) {
            snprintf(
                mensagem_log,
                sizeof(mensagem_log),
                "Negócio: empresa=%s quantidade=%d preço=%.2f comprador=%s vendedor=BV nova_cotação=%.2f acoes_disponiveis=%d.",
                livro->nome_empresa,
                qtd_negociada,
                preco_definitivo,
                comprador,
                nova_cotacao,
                acoes_restantes
            );
        } else {
            snprintf(
                mensagem_log,
                sizeof(mensagem_log),
                "Negócio: empresa=%s quantidade=%d preço=%.2f comprador=%s vendedor=%s nova_cotação=%.2f.",
                livro->nome_empresa,
                qtd_negociada,
                preco_definitivo,
                comprador,
                vendedor,
                nova_cotacao
            );
        }
        gravar_log("eventos_servidor.txt", mensagem_log);
    }

    if (ordem.ordem.quantidade > 0 &&
        !inserir_ordem_ordenada(indice, &ordem)) {
        char mensagem_log[192];
        snprintf(
            mensagem_log,
            sizeof(mensagem_log),
            "Erro: falha ao alocar espaço para a ordem #%d da corretora '%.*s'.",
            ordem.ordem.id_ordem,
            MAX_NOME - 1,
            ordem.ordem.corretora
        );
        gravar_log("eventos_servidor.txt", mensagem_log);
    }
}

static void *tarefa_ordens_pendentes(void *argumento) {
    (void) argumento;

    for (;;) {
        OrdemServidor ordem;

        pthread_mutex_lock(&buffer_ordens.mutex);
        while (buffer_ordens.count == 0 &&
               !buffer_ordens.produtores_terminados) {
            pthread_cond_wait(&buffer_ordens.cond_nao_vazio, &buffer_ordens.mutex);
        }

        if (buffer_ordens.count == 0 &&
            buffer_ordens.produtores_terminados) {
            pthread_mutex_unlock(&buffer_ordens.mutex);
            break;
        }

        ordem = buffer_ordens.buffer[buffer_ordens.out];
        buffer_ordens.out = (buffer_ordens.out + 1) % MAX_ORDENS_BUFFER;
        buffer_ordens.count--;
        pthread_cond_signal(&buffer_ordens.cond_nao_cheio);
        pthread_mutex_unlock(&buffer_ordens.mutex);

        processar_ordem_matching(&ordem);
    }

    return NULL;
}

static void responder_cotacoes(
    const MensagemBolsaValores *pedido,
    MensagemBolsaValores *resposta
) {
    pthread_rwlock_rdlock(&mercado.lock);
    resposta->num_elementos = mercado.num_empresas;
    memcpy(
        resposta->dados.cotacoes,
        mercado.empresas,
        (size_t) mercado.num_empresas * sizeof(Empresa)
    );
    pthread_rwlock_unlock(&mercado.lock);

    copiar_texto(
        resposta->mensagem,
        sizeof(resposta->mensagem),
        "Cotações consultadas com sucesso."
    );
    copiar_texto(
        resposta->id_corretora,
        sizeof(resposta->id_corretora),
        pedido->id_corretora
    );
}

static void processar_pedido(
    const MensagemBolsaValores *pedido,
    MensagemBolsaValores *resposta,
    const char *log_servidor,
    uint64_t id_sessao
) {
    preparar_resposta(pedido, resposta);

    switch (pedido->tipo) {
        case MSG_LISTAR_COTACOES:
            responder_cotacoes(pedido, resposta);
            break;

        case MSG_EMITIR_ORDEM: {
            char motivo[256] = "";

            pthread_rwlock_rdlock(&mercado.lock);
            int ordem_valida = validar_ordem(
                pedido->dados.ordem,
                mercado.empresas,
                mercado.num_empresas,
                motivo,
                sizeof(motivo)
            );
            pthread_rwlock_unlock(&mercado.lock);
            if (!ordem_valida) {
                gravar_log(
                    log_servidor,
                    motivo[0] != '\0' ? motivo : "Ordem inválida."
                );
                resposta->tipo = MSG_RESPOSTA_ERRO;
                snprintf(
                    resposta->mensagem,
                    sizeof(resposta->mensagem),
                    "%.*s",
                    (int) sizeof(resposta->mensagem) - 1,
                    motivo[0] != '\0' ? motivo : "Ordem inválida."
                );
            } else {
                OrdemCV ordem_aceite;
                int resultado_insercao = inserir_ordem_buffer(
                    &pedido->dados.ordem,
                    id_sessao,
                    &ordem_aceite
                );

                if (resultado_insercao <= 0) {
                    const char *motivo_rejeicao = resultado_insercao == 0
                        ? "Servidor em processo de encerramento."
                        : "Não há mais identificadores de ordem disponíveis.";
                    resposta->tipo = MSG_RESPOSTA_ERRO;
                    snprintf(
                        resposta->mensagem,
                        sizeof(resposta->mensagem),
                        "%.*s",
                        (int) sizeof(resposta->mensagem) - 1,
                        motivo_rejeicao
                    );
                    gravar_log(log_servidor, motivo_rejeicao);
                } else {
                    resposta->dados.ordem = ordem_aceite;
                    copiar_texto(
                        resposta->mensagem,
                        sizeof(resposta->mensagem),
                        "Ordem recebida e colocada em espera."
                    );
                    char mensagem_log[320];
                    snprintf(
                        mensagem_log,
                        sizeof(mensagem_log),
                        "Ordem VÁLIDA [%s/%s] tipo=%c empresa=%s quantidade=%d preço=%.2f | Ordem: #%d",
                        ordem_aceite.corretora,
                        ordem_aceite.investidor,
                        ordem_aceite.tipo,
                        ordem_aceite.nome_empresa,
                        ordem_aceite.quantidade,
                        ordem_aceite.preco,
                        ordem_aceite.id_ordem
                    );
                    gravar_log(log_servidor, mensagem_log);
                }
            }
            break;
        }

        case MSG_TERMINAR_SESSAO:
            copiar_texto(
                resposta->mensagem,
                sizeof(resposta->mensagem),
                "Ligação da corretora encerrada."
            );
            break;

        default:
            resposta->tipo = MSG_RESPOSTA_ERRO;
            copiar_texto(
                resposta->mensagem,
                sizeof(resposta->mensagem),
                "Operação desconhecida pelo servidor."
            );
            break;
    }
}

static int drenar_notificacoes_corretora(
    DescritorCorretora *corretora,
    int fd_socket,
    int fd_pipe,
    const char *id_corretora
) {
    char bytes[64];
    for (;;) {
        ssize_t resultado = read(fd_pipe, bytes, sizeof(bytes));
        if (resultado > 0) {
            continue;
        }
        if (resultado < 0 && errno == EINTR) {
            continue;
        }
        if (resultado < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
            perror("Servidor: erro ao drenar pipe de notificações");
            return 0;
        }
        break;
    }

    pthread_mutex_lock(&mutex_corretoras);
    corretora->despertar_pendente = 0;
    pthread_mutex_unlock(&mutex_corretoras);

    for (;;) {
        NotificacaoOrdemCV notificacao;
        pthread_mutex_lock(&mutex_corretoras);
        if (corretora->num_notificacoes == 0) {
            pthread_mutex_unlock(&mutex_corretoras);
            return 1;
        }

        notificacao =
            corretora->fila_notificacoes[corretora->notificacao_out];
        corretora->notificacao_out =
            (corretora->notificacao_out + 1) % MAX_NOTIFICACOES_CORRETORA;
        corretora->num_notificacoes--;
        pthread_mutex_unlock(&mutex_corretoras);

        MensagemBolsaValores mensagem;
        memset(&mensagem, 0, sizeof(mensagem));
        mensagem.tipo = MSG_NOTIFICACAO_TRANSACAO;
        copiar_texto(
            mensagem.id_corretora,
            sizeof(mensagem.id_corretora),
            id_corretora
        );
        mensagem.dados.notificacao = notificacao;

        if (!enviar_mensagem(fd_socket, &mensagem)) {
            return 0;
        }
    }
}

static void *atender_corretora(void *argumento) {
    DescritorCorretora *corretora = argumento;
    MensagemBolsaValores pedido;
    char id_corretora[MAX_NOME];
    int fd_socket;
    int fd_pipe;
    uint64_t id_sessao;

    pthread_mutex_lock(&mutex_corretoras);
    fd_socket = corretora->fd_socket;
    fd_pipe = corretora->fd_pipe[0];
    id_sessao = corretora->id_sessao;
    copiar_texto(
        id_corretora,
        sizeof(id_corretora),
        corretora->id_corretora
    );
    pthread_mutex_unlock(&mutex_corretoras);

    struct pollfd descritores[2] = {
        {.fd = fd_socket, .events = POLLIN, .revents = 0},
        {.fd = fd_pipe, .events = POLLIN, .revents = 0}
    };

    while (atomic_load(&em_execucao)) {
        pthread_mutex_lock(&mutex_corretoras);
        int ativa = corretora->ativa;
        pthread_mutex_unlock(&mutex_corretoras);
        if (!ativa) {
            break;
        }

        int resultado_poll = poll(descritores, 2, 500);
        if (resultado_poll < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("Servidor: erro em poll da corretora");
            break;
        }
        if (resultado_poll == 0) {
            continue;
        }

        if (descritores[0].revents & POLLIN) {
            if (!ler_todos(fd_socket, &pedido, sizeof(pedido))) {
                break;
            }
            terminar_strings_mensagem(&pedido);
            copiar_texto(
                pedido.id_corretora,
                sizeof(pedido.id_corretora),
                id_corretora
            );
            if (pedido.tipo == MSG_EMITIR_ORDEM) {
                copiar_texto(
                    pedido.dados.ordem.corretora,
                    sizeof(pedido.dados.ordem.corretora),
                    id_corretora
                );
            }

            MensagemBolsaValores resposta;
            processar_pedido(
                &pedido,
                &resposta,
                "eventos_servidor.txt",
                id_sessao
            );
            if (!enviar_mensagem(fd_socket, &resposta)) {
                break;
            }

            if (pedido.tipo == MSG_TERMINAR_SESSAO) {
                break;
            }
        }

        if (descritores[1].revents & POLLIN) {
            if (!drenar_notificacoes_corretora(
                    corretora,
                    fd_socket,
                    fd_pipe,
                    id_corretora
                )) {
                break;
            }
        }

        if ((descritores[0].revents & (POLLERR | POLLHUP | POLLNVAL)) ||
            (descritores[1].revents & (POLLERR | POLLHUP | POLLNVAL))) {
            break;
        }
    }

    if (atomic_load(&em_execucao) &&
        !inserir_cancelamento_corretora_buffer(id_corretora, id_sessao) &&
        atomic_load(&em_execucao)) {
        gravar_log(
            "eventos_servidor.txt",
            "Erro: não foi possível enfileirar o cancelamento da corretora."
        );
    }

    libertar_corretora(corretora);

    char mensagem_log[160];
    snprintf(
        mensagem_log,
        sizeof(mensagem_log),
        "Corretora '%s' desligada.",
        id_corretora
    );
    gravar_log("eventos_servidor.txt", mensagem_log);
    return NULL;
}

static int registar_corretora(
    int fd_socket,
    const MensagemBolsaValores *registo,
    MensagemBolsaValores *resposta
) {
    if (registo->tipo != MSG_REGISTAR_CORRETORA ||
        registo->id_corretora[0] == '\0') {
        printf("Registo de corretora rejeitado: pedido inválido.\n");
        gravar_log("eventos_servidor.txt", "Registo de corretora rejeitado: pedido inválido.");
        resposta->tipo = MSG_RESPOSTA_ERRO;
        copiar_texto(
            resposta->mensagem,
            sizeof(resposta->mensagem),
            "Pedido de registo inválido."
        );
        return 0;
    }

    if (strcmp(registo->id_corretora, "BV") == 0) {
        printf("Registo de corretora 'BV' rejeitado: identificador reservado.\n");
        gravar_log(
            "eventos_servidor.txt",
            "Registo de corretora rejeitado: identificador 'BV' reservado."
        );
        resposta->tipo = MSG_RESPOSTA_ERRO;
        copiar_texto(
            resposta->mensagem,
            sizeof(resposta->mensagem),
            "O identificador 'BV' está reservado."
        );
        return 0;
    }

    int indice = reservar_corretora(fd_socket, registo->id_corretora);
    if (indice == -2) {
        char mensagem_log[160];
        snprintf(
            mensagem_log,
            sizeof(mensagem_log),
            "Registo de corretora '%s' rejeitado: identificador duplicado.",
            registo->id_corretora
        );
        printf("Registo de corretora '%s' rejeitado: identificador duplicado.\n", registo->id_corretora);
        gravar_log("eventos_servidor.txt", mensagem_log);
        resposta->tipo = MSG_RESPOSTA_ERRO;
        copiar_texto(
            resposta->mensagem,
            sizeof(resposta->mensagem),
            "Já existe uma corretora com esse identificador."
        );
        return 0;
    }

    if (indice == -3) {
        gravar_log(
            "eventos_servidor.txt",
            "Registo de corretora rejeitado: falha interna ao inicializar canal da corretora."
        );
        resposta->tipo = MSG_RESPOSTA_ERRO;
        copiar_texto(
            resposta->mensagem,
            sizeof(resposta->mensagem),
            "Erro interno ao inicializar canal da corretora."
        );
        return 0;
    }

    if (indice == -1) {
        char mensagem_log[160];
        snprintf(
            mensagem_log,
            sizeof(mensagem_log),
            "Registo de corretora '%s' rejeitado: limite máximo atingido.",
            registo->id_corretora
        );
        printf("Registo de corretora '%s' rejeitado: limite atingido.\n", registo->id_corretora);
        gravar_log("eventos_servidor.txt", mensagem_log);
        resposta->tipo = MSG_RESPOSTA_ERRO;
        copiar_texto(
            resposta->mensagem,
            sizeof(resposta->mensagem),
            "Limite máximo de corretoras atingido."
        );
        return 0;
    }

    resposta->tipo = MSG_RESPOSTA_OK;
    copiar_texto(
        resposta->id_corretora,
        sizeof(resposta->id_corretora),
        registo->id_corretora
    );
    copiar_texto(
        resposta->mensagem,
        sizeof(resposta->mensagem),
        "Corretora registada com sucesso."
    );

    if (!enviar_mensagem(fd_socket, resposta)) {
        libertar_corretora(&corretoras[indice]);
        return -1;
    }

    pthread_t thread;
    if (pthread_create(&thread, NULL, atender_corretora, &corretoras[indice]) != 0) {
        libertar_corretora(&corretoras[indice]);
        return -1;
    }

    pthread_mutex_lock(&mutex_corretoras);
    corretoras[indice].thread = thread;
    corretoras[indice].thread_criada = 1;
    pthread_mutex_unlock(&mutex_corretoras);

    printf("Corretora '%s' registada.\n", registo->id_corretora);
    char mensagem_log[160];
    snprintf(
        mensagem_log,
        sizeof(mensagem_log),
        "Corretora '%s' registada com sucesso.",
        registo->id_corretora
    );
    gravar_log("eventos_servidor.txt", mensagem_log);
    return 1;
}

static void encerrar_corretoras(void) {
    pthread_mutex_lock(&mutex_corretoras);

    for (int i = 0; i < MAX_CORRETORAS; i++) {
        if (corretoras[i].ativa) {
            if (corretoras[i].fd_socket >= 0) {
                shutdown(corretoras[i].fd_socket, SHUT_RDWR);
            }
            sinalizar_corretora_locked(&corretoras[i]);
        }
    }

    pthread_mutex_unlock(&mutex_corretoras);

    for (int i = 0; i < MAX_CORRETORAS; i++) {
        pthread_t thread;
        int precisa_join = 0;

        pthread_mutex_lock(&mutex_corretoras);
        if (corretoras[i].thread_criada) {
            thread = corretoras[i].thread;
            corretoras[i].thread_criada = 0;
            precisa_join = 1;
        }
        pthread_mutex_unlock(&mutex_corretoras);

        if (precisa_join) {
            pthread_join(thread, NULL);
        }
    }
}

int main(int argc, char *argv[]) {
    const char *log_servidor = "eventos_servidor.txt";
    const char *ficheiro_empresas = "bvdata.txt";
    pthread_t thread_ordens;

    if (argc > 2) {
        fprintf(stderr, "Uso correto: %s [ficheiro_bvdata]\n", argv[0]);
        return EXIT_FAILURE;
    }
    if (argc == 2) {
        ficheiro_empresas = argv[1];
    }

    configurar_sinais();
    gravar_log(log_servidor, "=== ARRANQUE DO SERVIDOR DA BOLSA ===");

    if (!inicializar_estado(ficheiro_empresas, log_servidor)) {
        fprintf(stderr, "Falha ao inicializar o servidor.\n");
        gravar_log(log_servidor, "=== ENCERRAMENTO POR FALHA CRÍTICA ===");
        return EXIT_FAILURE;
    }

    socket_servidor = criar_socket_servidor();
    if (socket_servidor < 0) {
        gravar_log(log_servidor, "Erro crítico: não foi possível criar o socket da Bolsa.");
        libertar_ordens_dinamicas();
        destruir_sincronizacao_servidor();
        return EXIT_FAILURE;
    }

    if (pthread_create(&thread_ordens, NULL, tarefa_ordens_pendentes, NULL) != 0) {
        fprintf(stderr, "Erro: não foi possível criar a tarefa de ordens.\n");
        gravar_log(log_servidor, "Erro crítico: não foi possível criar a tarefa de ordens.");
        close(socket_servidor);
        libertar_ordens_dinamicas();
        destruir_sincronizacao_servidor();
        return EXIT_FAILURE;
    }

    printf(
        "Servidor iniciado na porta %d com %d empresas cotadas.\n",
        PORTA_BV,
        mercado.num_empresas
    );

    while (atomic_load(&em_execucao)) {
        recolher_corretoras_terminadas();

        struct pollfd descritor_poll = {
            .fd = socket_servidor,
            .events = POLLIN,
            .revents = 0
        };
        int resultado_poll = poll(&descritor_poll, 1, 500);
        if (resultado_poll == 0) {
            continue;
        }
        if (resultado_poll < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("Servidor: erro em poll");
            break;
        }

        struct sockaddr_in endereco_cliente;
        socklen_t tamanho_endereco = sizeof(endereco_cliente);
        int fd_corretora = accept(
            socket_servidor,
            (struct sockaddr *)&endereco_cliente,
            &tamanho_endereco
        );

        if (fd_corretora < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (atomic_load(&em_execucao)) {
                perror("Servidor: erro em accept");
            }
            break;
        }

        MensagemBolsaValores registo;
        MensagemBolsaValores resposta;
        memset(&registo, 0, sizeof(registo));
        memset(&resposta, 0, sizeof(resposta));

        struct timeval tempo_limite = {5, 0};
        setsockopt(
            fd_corretora,
            SOL_SOCKET,
            SO_RCVTIMEO,
            &tempo_limite,
            sizeof(tempo_limite)
        );

        if (!ler_todos(fd_corretora, &registo, sizeof(registo))) {
            close(fd_corretora);
            continue;
        }
        terminar_strings_mensagem(&registo);

        struct timeval sem_limite = {0, 0};
        setsockopt(
            fd_corretora,
            SOL_SOCKET,
            SO_RCVTIMEO,
            &sem_limite,
            sizeof(sem_limite)
        );

        preparar_resposta(&registo, &resposta);
        int resultado_registo = registar_corretora(
            fd_corretora,
            &registo,
            &resposta
        );

        if (resultado_registo == 0) {
            enviar_mensagem(fd_corretora, &resposta);
            close(fd_corretora);
        }
    }

    atomic_store(&em_execucao, 0);
    if (socket_servidor >= 0) {
        close(socket_servidor);
        socket_servidor = -1;
    }

    pthread_mutex_lock(&buffer_ordens.mutex);
    pthread_cond_broadcast(&buffer_ordens.cond_nao_cheio);
    pthread_mutex_unlock(&buffer_ordens.mutex);

    encerrar_corretoras();

    pthread_mutex_lock(&buffer_ordens.mutex);
    buffer_ordens.produtores_terminados = 1;
    pthread_cond_broadcast(&buffer_ordens.cond_nao_vazio);
    pthread_mutex_unlock(&buffer_ordens.mutex);

    pthread_join(thread_ordens, NULL);

    if (!guardar_empresas(
            ficheiro_empresas,
            mercado.empresas,
            mercado.num_empresas,
            log_servidor
        )) {
        fprintf(stderr, "Aviso: não foi possível guardar o estado do mercado.\n");
    }

    libertar_ordens_dinamicas();
    destruir_sincronizacao_servidor();

    gravar_log(log_servidor, "=== ENCERRAMENTO DO SERVIDOR ===");
    return EXIT_SUCCESS;
}
