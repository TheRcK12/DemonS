# Destino dos Caçadores — pacote Railway com cooperativo online

Esta pasta contém o jogo e um servidor Node.js + Socket.IO para salas cooperativas pelo domínio Railway.

## Recursos online desta versão

- Salas privadas por código de 6 caracteres, com até 4 jogadores.
- Movimento, área, nome, patente, nível, respiração, visual pixel art e animações de espada sincronizados.
- Um líder da sala mantém a simulação compartilhada de inimigos, vida dos onis, Kizuki, Artes Demoníacas de Sangue e relógio da região.
- Ataques básicos e formas dos convidados enviam dano ao líder; o líder distribui o estado atualizado dos inimigos.
- A IA pode perseguir e atacar o jogador mais próximo da sala, incluindo convidados.
- Mortes de onis e recompensas de XP/domínio são comunicadas aos demais integrantes.
- Chat simples entre os membros da sala.
- Reconexão tenta retornar à sala anterior usando o código salvo na sessão do navegador.

## O que continua individual / limitações desta primeira versão

- O save da carreira fica no `localStorage` de cada navegador.
- Nome, atributos, patente, nível e progressão de história continuam individuais.
- O estado do mundo compartilhado é simulado pelo líder. Os jogadores devem permanecer na mesma região durante a sessão cooperativa; a simulação de regiões diferentes simultaneamente ainda não está implementada.
- Missões e objetivos de história não são uma campanha totalmente compartilhada. Interações narrativas e conclusão de etapas podem exigir ação do líder ou serem individuais.
- Salas ficam em memória e são encerradas quando o servidor reinicia ou sofre redeploy.
- Mantenha uma única réplica. Para várias réplicas, será necessário Redis e o adapter do Socket.IO.

## Rodar localmente

Requer Node.js 22 ou superior.

```bash
npm install
npm start
```

Abra `http://localhost:3000` em duas janelas ou navegadores. Crie uma sala em uma janela e entre com o código na outra.

## Publicar no Railway

1. Envie o conteúdo desta pasta para um repositório GitHub. A raiz do repositório deve conter `Dockerfile`, `railway.json`, `server.js`, `package.json` e `public/`.
2. No Railway, crie um projeto e selecione **Deploy from GitHub Repo**.
3. Escolha o repositório. O Railway constrói o serviço usando o `Dockerfile`.
4. Em **Settings → Networking → Public Networking**, gere um domínio Railway ou associe seu domínio próprio.
5. Mantenha uma réplica. As salas estão em memória nesta versão.
6. Abra o domínio em dois dispositivos, crie uma sala e compartilhe o código.

O servidor lê a variável `PORT` fornecida pelo Railway e escuta em `0.0.0.0`. O endpoint `/health` é usado como healthcheck. O Socket.IO serve seu próprio cliente em `/socket.io/socket.io.js`, sem CDN externa.

## Comandos

- Instalação: `npm install`
- Inicialização: `npm start`
- Verificação de sintaxe: `npm run check`
