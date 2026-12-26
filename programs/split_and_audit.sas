/* Sorts claims into three tables and writes a control total at the end.
   Watch out: DELETE stops the row at once, so the counter below it does not see it. */
/* input claims: claim_id $6 key, amount 8, kind $6, checked $1 */

data small large rejected(keep=claim_id reason) audit(keep=seen total);
  set claims end=eof;
  length reason $20;
  if amount = . then do;
    reason = 'no amount';
    output rejected;
  end;
  else if amount < 0 then do;
    reason = 'negative: ' || kind;
    output rejected;
  end;
  else do;
    seen + 1;
    total + amount;
    if amount > 1000 then do;
      if checked ne 'Y' then flag = 1;
      output large;
    end;
    else output small;
  end;
  if eof then output audit;
run;
