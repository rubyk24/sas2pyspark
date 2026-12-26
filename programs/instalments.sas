/* Pays a debt back in monthly instalments until nothing is left.
   The number of turns depends on the row, so the rules leave this step to the agent or a person. */
/* input debts: debt_id $4 key, amount 8, monthly 8 */

data instalments;
  set debts;
  where amount > 0 and monthly >= 50;
  left_over = amount;
  month = 0;
  do while (left_over > 0);
    month + 1;
    pays = min(monthly, left_over);
    left_over = left_over - pays;
  end;
  keep debt_id amount monthly month pays;
run;
