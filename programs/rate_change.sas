/* Corrections overwrite the amounts of a claim, line by line.
   Watch out: `amount` is in both data sets. The correction wins on the first line only, because after
   that SAS has nothing left to read from it. */
/* input lines: claim_id $4, line_no 8, amount 8 */
/* input corrections: claim_id $4 key, amount 8, reason $10 */

proc sort data=lines;       by claim_id line_no; run;
proc sort data=corrections; by claim_id; run;

data corrected;
  merge lines(in=l) corrections(in=c);
  by claim_id;
  if l;
  changed = c;
run;
