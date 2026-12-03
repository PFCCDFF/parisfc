-- Médical → séances kiné : axes de rééducation travaillés, lien vers une pathologie du dossier,
-- alerte au médecin (demande d'évaluation + question), marquée traitée par le médecin.
alter table seances_kine add column if not exists axes             text[];
alter table seances_kine add column if not exists pathologie_id    bigint references pathologies (id) on delete set null;
alter table seances_kine add column if not exists alerte_medecin   boolean not null default false;
alter table seances_kine add column if not exists question_medecin text;
alter table seances_kine add column if not exists alerte_traitee   boolean not null default false;
