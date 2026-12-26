/* The last claim of every member, and how many there were.
   Watch out: two claims on the same day. SAS keeps the order of the file. */
/* input claims: claim_id $6 key, member_id $4, service_date date9., paid 8 */

proc sort data=claims out=sorted;
  by member_id service_date;
run;

data latest_claim;
  set sorted;
  by member_id;
  if first.member_id then visits = 0;
  visits + 1;
  if last.member_id;
  keep member_id claim_id service_date visits;
run;
