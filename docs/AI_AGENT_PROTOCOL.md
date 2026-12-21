# Protocole des agents IA

État : phase B. Règles : `../AGENTS.md`.

## Capacités d'orchestration constatées (21/12/2026)

- Claude Code avec sous-agents (outil `Agent`), modèles Haiku, Sonnet, Opus, Fable.
- Isolation par worktree git disponible pour les sous-agents.
- Workflows multi-agents disponibles mais seulement sur demande explicite du propriétaire.
- Agent Teams : non vérifié.
- Règle du propriétaire (`~/IA/CLAUDE.md`) : Haiku et Sonnet écrivent le code ; Opus et Fable coordonnent et vérifient.

## Skill `ponytail`

- Trouvé dans la liste des skills installés : `ponytail:ponytail` (mode de travail),
  `ponytail:ponytail-audit` (audit d'un dépôt entier, rapport seul),
  `ponytail:ponytail-review` (revue qualité), `ponytail:ponytail-debt`.
- Invocation : outil `Skill` avec le nom ci-dessus, ou `/ponytail-audit` par l'utilisateur.
- `ponytail:ponytail` est actif dans la session de phase A (chargé par un hook au démarrage).
- Premier audit enregistré : relecture de phase B, `MANUAL_FALLBACK`, 21/12/2026 (`reports/audits/2026-12-21-phase-b.md`). Aucun audit ponytail lancé.

## Repli manuel (`MANUAL_FALLBACK`)

Utilisé si ponytail est indisponible ou échoue (statut `NOT_RUN_UNAVAILABLE`). Jamais présenté comme un audit ponytail.
Liste de contrôle minimale :
1. Le relecteur n'est pas l'auteur ; il lit le diff réel et le code autour.
2. Chemins d'erreur : `Result` partout, aucun `panic!` sur erreur de bus/pilote.
3. Files et attentes bornées (`canal(cap)`, `tokio::time::timeout`).
4. Aucun blocage dans une tâche async (`spawn_blocking` pour SQLite).
5. Tests ajoutés pour toute nouvelle branche ; `cargo fmt`, `clippy -D warnings`, `cargo test` passent.
6. Aucun port ouvert, aucun fichier supprimé sans accord du propriétaire.
7. Enregistrer : date, commit, périmètre, relecteur, constats, gravité, statut.
