/* One row for every month in which a member had cover.
   Watch out: INTCK counts month borders, so 31 January to 1 February is one month. */
/* input cover: member_id $4, start_date date9., end_date date9., plan $4 */

data member_months;
  set cover;
  if start_date = . or end_date = . then delete;
  do i = 0 to intck('month', start_date, end_date);
    month = intnx('month', start_date, i);
    full = (start_date <= month and intnx('month', month, 0, 'e') <= end_date);
    output;
  end;
  keep member_id plan month full;
  format month yymmdd10.;
run;

proc means data=member_months nway noprint;
  class month plan;
  var full;
  output out=months_by_plan(drop=_type_ _freq_) n=members sum=full_months;
run;
