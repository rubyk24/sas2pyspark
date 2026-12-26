/* One row per provider with a column for each quarter.
   The new columns come from the data, so the rules leave this step to the agent or a person. */
/* input costs: provider $3, quarter $2, paid 8 */

proc means data=costs(where=(quarter in ('Q1', 'Q2', 'Q3', 'Q4'))) nway noprint;
  class provider quarter;
  var paid;
  output out=totals(drop=_type_ _freq_) sum=paid;
run;

proc transpose data=totals out=quarters_across(drop=_name_);
  by provider;
  id quarter;
  var paid;
run;
