-- seances_kine : colonnes renommées comme la table staff_actions de l'app d'Emma
-- (Monitoring staff D1, doc du 03/12/2026). L'empreinte anti-doublon ne change pas.
alter table seances_kine rename column kine          to praticien;
alter table seances_kine rename column type_seance   to action;
alter table seances_kine rename column observations  to resume;
alter table seances_kine rename column disponibilite to statut;
