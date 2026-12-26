"""provider_costs_sql.sas, with the same SQL text given to Spark.

In SAS a missing number passes `paid < 5000`, and empty keys match each other. In Spark both kinds
of rows quietly disappear.
"""


def run(tables):
    result = tables["claims"].sparkSession.sql(
        """
        select coalesce(c.provider, '') as provider,
               coalesce(p.name, 'unknown') as name,
               cast(count(*) as double) as claims,
               cast(count(distinct c.code) as double) as codes,
               sum(c.paid) as paid,
               avg(c.paid) as average,
               max(c.paid) - min(c.paid) as spread
        from {c} c left join {p} p on c.provider = p.provider
        where c.paid < 5000
        group by c.provider, p.name
        having count(*) > 1
        """,
        c=tables["claims"],
        p=tables["providers"],
    )
    return {"provider_costs": result}
