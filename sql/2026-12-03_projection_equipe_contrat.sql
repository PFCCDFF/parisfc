-- Projection : équipe projetée (U19, U23, D1) et statut contractuel (Contrat pro, Convention,
-- Non conventionnée) de chaque joueuse — projection_utils.EQUIPES / CONTRATS.
alter table projection_effectif add column if not exists equipe text;
alter table projection_effectif add column if not exists contrat text;
