-- Revenue per event since June. The join condition between sales and listing is missing,
-- so every sale is paired with every listing: about 33 billion rows.
select l.eventid, sum(s.pricepaid) as revenue, count(*) as tickets
from sales s, listing l
where s.saletime >= '2008-06-01' and l.listtime >= '2008-01-01'
group by l.eventid
order by revenue desc
limit 20;
