/* A macro that writes the same report for several years. */
/* input claims: claim_id $6 key, provider $4, service_date date9., paid 8 */
%let first = 2023;
%let last = 2024;

%macro yearly(min_paid=0);
  %do year = &first %to &last;
    data claims_&year;
      set claims;
      where year(service_date) = &year and paid > &min_paid;
      half = 'H1';
      if month(service_date) > 6 then half = 'H2';
    run;

    proc means data=claims_&year nway noprint;
      class provider;
      var paid;
      output out=report_&year(drop=_type_ _freq_) sum=paid_&year n=claims_&year;
    run;
  %end;

  data report;
    merge
    %do year = &first %to &last;
      report_&year
    %end;
    ;
    by provider;
    %if &last > &first %then %do;
      change = paid_&last - paid_&first;
    %end;
  run;
%mend;

%yearly(min_paid=10)
