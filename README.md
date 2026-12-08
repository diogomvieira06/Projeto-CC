# Sistema Publish/Subscribe — CC TP2 (PL3-G5)

Sistema publish/subscribe para a difusão de leituras de sensores ambientais, desenvolvido em Python para Comunicações por Computador (Universidade do Minho, 2026/27).

Usa dois protocolos próprios:

- **SubControl** (TCP): plano de controlo, ou seja, sessões, subscrições e anúncios entre brokers;
- **EventCast** (UDP): plano de dados, ou seja, publicações e confirmações, com fiabilidade própria (selective repeat e controlo de congestão ao estilo do TCP Reno).

**Grupo:** Diogo Vieira (a109744), Pedro Costa (a107375), Carlos Martins (a109507)

## Executar

```bash
./run.sh <publisher|subscriber|broker> --id <id> --config <ficheiro>
```

Exemplo:

```bash
./run.sh broker --id broker1 --config configs/fase3/broker1.conf
```

## Testes no CORE

```bash
bash demo/teste.sh <teste>      # f1, f2-1 … f2-5, f3-1, f3-2, f3-3, f4-0, f4-1, f4-2
bash demo/teste.sh parar        # termina todos os processos
```

Os resultados e a metodologia estão em `docs/testes.md`.

## Testes automáticos

```bash
python3 -m unittest discover tests
```

## Estrutura

| Pasta | Conteúdo |
|---|---|
| `src/` | Código: `common/` (protocolos, fiabilidade, tópicos), `broker/`, `publisher/`, `subscriber/` |
| `configs/` | Configurações de cada fase |
| `demo/` | Script de testes no CORE |
| `tools/` | `check_logs.py` (verifica os registos) e `ligacoes.py` (tráfego entre brokers) |
| `tests/` | Testes automáticos |
| `docs/` | Documentação dos testes |
| `relatorio.pdf` | Relatório final |