/* Hospital and doctor claims in one table.
   Watch out: each source has a column the other one lacks, and `source` is cut to its first length. */
/* input hospital: claim_id $5, paid 8, days_in 8 */
/* input doctor: claim_id $5, paid 8, visit_type $6 */

data all_claims;
  set hospital(in=h) doctor(in=d rename=(visit_type=kind));
  if h then source = 'IP';
  else source = 'DOCTOR';
  if d and kind = '' then kind = 'none';
  per_day = paid / days_in;
run;

proc sort data=hospital; by claim_id; run;
proc sort data=doctor;   by claim_id; run;

data in_order;
  set hospital doctor;
  by claim_id;
  if first.claim_id then line = 0;
  line + 1;
run;
