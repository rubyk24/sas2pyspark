/* Hospital stays that begin within 30 days of the last one.
   Watch out: `last_out` is read before it is set, so it still has the value of the row before. */
/* input stays: patient_id $4, start_date date9., end_date date9., hospital $5 */

proc sort data=stays;
  by patient_id start_date end_date;
run;

data readmissions;
  set stays;
  by patient_id;
  length last_place $5;
  retain last_out last_place;
  if first.patient_id then do;
    last_out = .;
    last_place = '';
    episode = 0;
  end;
  gap = start_date - last_out;
  back = (gap ne . and gap <= 30);
  moved = (back and hospital ne last_place);
  if not back then episode + 1;
  last_out = end_date;
  last_place = hospital;
  format last_out date9.;
run;

proc sql;
  create table by_hospital as
  select hospital, count(*) as stays, sum(back) as returned, mean(back) as rate
  from readmissions
  group by hospital;
quit;
