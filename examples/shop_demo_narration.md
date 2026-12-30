# Narration of the shop demo video

## A report that changes by itself

- On Monday, Priya in Mumbai buys coffee for 120 dollars.
- Monday's sales report is simple: Mumbai 120, London 80, Singapore 50.
- On Tuesday, Priya moves to Bengaluru, and the shop updates the customer table.
- Now open the report about Monday again. Mumbai is gone.
- Monday's sales did not change, and no one made a mistake. The table simply forgot where Priya lived.

## Why the table forgot

- Here is what happened. The customer table keeps one row for each customer.
- When Priya moved, the new city was written over the old one.
- To answer questions about the past, the table must keep both rows, and know when each one was true.
- That is what loadx does. It is a small Python library for Spark and Databricks.
- You give it your data and a key. It works out what changed, and writes it to the table.

## Monday: the first load

- Let's build that table. This is the notebook, with its real results.
- Monday's export has three customers: Priya, Tom and Mei.
- SCD2 is the load that keeps history. It needs a table name, the column that identifies a customer, and a date on every row.
- The table does not exist yet, so loadx creates it, and adds a few columns of its own.
- Valid from says when a row became true. Valid until says when it stopped. The year 9999 means: still true today.

## Tuesday: Priya moves

- On Tuesday, the shop sends all its customers again.
- Priya is now in Bengaluru. Lena from Berlin is new. Tom and Mei did not change.
- So how many rows will loadx write?
- Three. We can check that first, with preview. It shows the changes, and writes nothing.
- Priya's Mumbai row is closed. A Bengaluru row is added. And Lena is added.
- Now the real load. It is the same call as on Monday.
- Both of Priya's rows are there, and each one has its dates. Tom and Mei were left alone.

## Wednesday: Tom is missing

- On Wednesday, the full customer list arrives again, but Tom is not on it.
- So loadx treats that customer as deleted. It closes Tom's row on Wednesday, and marks it.
- The row itself stays, so older reports can still find it.
- Drawn as a timeline, this is the whole idea. Every customer is a line, and every change starts a new piece.
- Pick any day, read straight down, and you see the customers as they were on that day.

## The report, fixed

- Back to the sales report. Each order now looks up the customer row that was true on the day of the order.
- The join needs one extra condition. The order date must be on or after valid from, and before valid until.
- And Monday reads the way it did on Monday. Mumbai 120, London 80, Singapore 50.
- It will still say that next year, wherever Priya lives by then.

## When things go wrong

- Real jobs fail, and files arrive late. So here are three bad days.
- First, the job runs twice. The second run changes nothing: zero rows added, zero rows updated.
- Second, Tuesday's old file arrives after Wednesday's. loadx refuses it, so the history stays in order.
- Third, the export breaks off, and holds only one customer. Should everyone else be closed as deleted?
- No. We set a limit of ten percent. Two of three customers are missing, so the load stops before it writes anything.

## Four more ways to load

- Not every table needs history. The shop has four more tables, and each one needs a different load.
- Products only need today's price. SCD1 updates the coffee beans from 12 to 14 dollars, and adds the grinder. The old price is not kept.
- Tuesday's orders are sent again, with a correction. Overwrite replaces only Tuesday, and leaves Monday alone.
- Page views never change once they happen. For those, use append. It adds the new ones. But run it twice, and they are in there twice.
- And for shipments, the database sends a list of changes: update this one, delete that one, insert another. For each shipment, the CDC loader uses the latest change.

## Which one do I use?

- So how do you choose? Ask what your source sends you, and whether you need the old values.
- You get rows, and need the past? Use SCD2. Only today matters? Use SCD1. And if you only get the changed rows, tell SCD2, so it does not close the rest.
- Replacing a whole day, or a whole table? Overwrite. New events that never change? Append.
- And if you get a list of inserts, updates and deletes, use CDC, with or without history.
- Let's try one. A supplier's price list arrives every night, and finance asks what a price was last March. Which load is it?
- SCD2, because finance needs the old values.

## Put it in a daily job

- For a daily job, you can write all of this down once, above a function.
- The name of the table, its key, and how to write it. The function only returns the rows.
- Then your job calls load, with the day. We ran all three days this way, and got the same history.
- And for a team that works only in SQL, loadx can write each day's load as a SQL script.

## Start with one table

- So, remember three things.
- A table that overwrites will forget. SCD2 keeps every version, with its dates.
- One call does the load, and you can preview it first.
- Late files are refused, and you can set a limit that stops a broken export.
- Install loadx, pick one table that keeps losing its past, and load two days of it. Where something changed, you will see both versions.
