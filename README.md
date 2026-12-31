# Sistema de Mercado de Valores Mobiliários

Aplicação de Sistemas Operativos para a gestão de empresas cotadas, corretoras
e investidores, com comunicação local por FIFOs e comunicação com a Bolsa por
TCP.

## Componentes

- `servidor_bolsa`: mantém o mercado, regista corretoras, recebe ordens,
  executa o matching e persiste os dados de mercado;
- `corretora`: gere as sessões e carteiras dos investidores e comunica com o
  servidor da Bolsa;
- `investidor`: interface de linha de comandos para consultar cotações,
  consultar a carteira e submeter ou acompanhar ordens.

O fluxo de comunicação é:

```text
investidor --FIFO--> corretora --TCP--> servidor_bolsa
```

## Dados de mercado

Por omissão, o servidor lê `bvdata.txt` na pasta do projeto. Cada linha não
vazia contém quatro campos separados por espaços:

```text
<empresa> <ações_disponíveis> <valor_nominal> <última_cotação>
```

Por exemplo, a primeira linha do ficheiro fornecido é:

```text
EDP 180000 3.20 3.65
```

O ficheiro `bvdata.txt` fornecido na raiz contém 75 empresas. O nome da empresa
é um único campo composto por caracteres alfanuméricos ASCII, sem espaços,
acentos ou hífenes. As ações disponíveis são um número inteiro não negativo;
o valor nominal e a última cotação são valores numéricos positivos.

## Compilação

```bash
make
```

O alvo predefinido compila apenas `servidor_bolsa`, `corretora` e `investidor`;
não inicia processos de teste nem ocupa a porta TCP. A compilação usa GCC com
`-Wall -Wextra -pthread -g` e a ligação usa `-pthread -lm`.

Alvos auxiliares:

```bash
make clean       # remove objetos e executáveis
make clean-logs  # remove eventos_*.txt
make asan        # compila com AddressSanitizer e UndefinedBehaviorSanitizer
make tsan        # compila com ThreadSanitizer
```

Os alvos `asan` e `tsan` limpam e voltam a compilar os executáveis com o
sanitizador correspondente.

## Execução

Inicie primeiro o servidor, usando `bvdata.txt` ou indicando outro ficheiro de
dados:

```bash
./servidor_bolsa
./servidor_bolsa outro_bvdata.txt
```

O servidor escuta em `127.0.0.1:8080`. Noutro terminal, inicie uma corretora
com um identificador único:

```bash
./corretora XTB
```

Também é possível indicar o endereço IP do servidor:

```bash
./corretora XTB 127.0.0.1
```

Por fim, inicie um investidor associado à corretora:

```bash
./investidor XTB ALBERTO
```

O servidor admite até cinco corretoras com identificadores diferentes. Durante
a execução são gerados os logs `eventos_servidor.txt` e
`eventos_corretora_<ID>.txt`.

Para terminar, feche as sessões dos investidores e envie `SIGINT` ao servidor.
O servidor persiste o estado atualizado no ficheiro de dados e fecha as
ligações TCP; as corretoras ligadas detetam o EOF e terminam ordenadamente.

## Testes de integração

Execute a suite completa com:

```bash
make test
```

Este alvo depende da compilação e executa `python3 testes.py`. A suite usa
apenas a biblioteca padrão do Python, valida os fluxos de configuração,
admissão, ordens, matching, persistência, concorrência e escala, e apresenta
métricas de latência e utilização de memória. Os cenários são executados em
diretórios temporários isolados em `/tmp` e removem os processos e FIFOs que
criam. A execução completa demora tipicamente cerca de 4–5 segundos com os
executáveis já compilados; o `bvdata.txt` da raiz não é alterado.

Também é possível executar cenários seletivamente:

```bash
python3 testes.py T7
python3 testes.py T1 T3
```

| Cenário | O que valida | Comando isolado |
|---|---|---|
| T1 | Carregamento das 75 empresas reais de `bvdata.txt` e limites de admissão: 5 corretoras, ID reservado `BV`, duplicados e 20.º/21.º investidor | `python3 testes.py T1` |
| T2 | Motor de matching: mercado primário, prioridade preço-tempo FIFO, execução parcial, remoção de ativo a zero (`memmove`) e persistência em `SIGINT` | `python3 testes.py T2` |
| T3 | Proteção concorrente contra *double-spending*: 5 vendas simultâneas sincronizadas por barreira sobre saldo limitado | `python3 testes.py T3` |
| T4 | Limite de 30 ordens pendentes e janela deslizante das 30 transações mais recentes | `python3 testes.py T4` |
| T5 | Tolerância a falhas: `SIGKILL` numa corretora, expansão dinâmica do livro (`realloc`), purga de 10 ordens órfãs, isolamento por `id_sessao` e encerramento por EOF da Bolsa | `python3 testes.py T5` |
| T6 | Contenção multi-corretora: 5 corretoras × 4 investidores, 100 ordens concorrentes, negócios secundários e lei de conservação | `python3 testes.py T6` |
| T7 | Simulação de escala e desempenho: 100 empresas, 5 corretoras, 50 investidores concorrentes, 500 ordens, 150 consultas, conservação exata de 50 000 ações, percentis de latência (`p50`/`p95`/`p99`) e pico de memória (`VmHWM`) | `python3 testes.py T7` |

Antes de executar os testes, confirme que a porta `127.0.0.1:8080` está livre.
Os testes verificam essa condição e falham com uma indicação clara se já
existir um servidor a utilizá-la.

## Ficheiros gerados

Os ficheiros objeto, os executáveis e os logs `eventos_*.txt` são ignorados
pelo Git. Os FIFOs de comunicação são criados em `/tmp` e removidos durante o
encerramento normal dos processos.
