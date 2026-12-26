/* Totals by state and plan, with subtotals.
   Watch out: PROC MEANS leaves out rows without a state or plan, also from the grand total. */
/* input claims: claim_id $6 key, state $2, plan $4, paid 8 */

proc means data=claims noprint;
  class state plan;
  var paid;
  output out=summary n=claims sum=total mean=average max=highest;
run;

proc means data=claims(where=(paid > 0)) nway noprint missing;
  class state;
  var paid;
  output out=by_state(drop=_type_ rename=(_freq_=rows)) sum=total std=spread nmiss=empty;
run;

data shares;
  set summary;
  if _type_ = 3 and total > 0;
  if average > 500 then note = 'high';
run;
