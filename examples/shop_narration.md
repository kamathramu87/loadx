# loadx in practice: narration

For data engineers who already know SCD2. Every result on screen comes from `shop/tour.py`.

## What loadx is

- This is loadx: a PySpark library that loads Delta tables, on Databricks or any Spark with Delta.
- You know SCD2, so you know the code behind it. Hash the columns. Compare with the active rows. Close the old version, insert the new one. Catch the deletes. Then merge.
- With loadx, that is one call.
- And history is only one way to load. There are loaders for SCD1, overwrite, append and change feeds, and they follow the same pattern.
- In the next minutes, we load a table, set the options, go through every loader, and then put it all in a real project.

## Your first load

- Install it in a notebook without dependencies, so pip leaves the Spark of Databricks alone.
- Then create a loader, and call load. It takes a DataFrame with a snapshot date, a table name, and the business keys.
- The table is missing, so loadx creates it. Your columns come first, then the validity dates and the flags.
- The next day, you run the same call with the new snapshot. Priya moved, so one version is closed, and one is added.
- Load returns a summary with those counts, ready for your logs.
- And if you want to look first, call preview. It takes the same arguments, runs the same checks, and writes nothing.

## Fit it to your tables

- Your warehouse has its own conventions, so here are the options you will use most.
- Business keys can be one column, or a list.
- Ignore columns skips audit columns, such as updated at, so they never create a version.
- With SCD columns, you rename what loadx adds. Here, valid from becomes start date, and active flag becomes is current.
- Validity type switches from timestamps to dates. With an inclusive end, a version stops the day before the next one starts.
- And the open end date can be the year 9999, or null.
- Same data, same change, but now the table follows your rules.

## Archives, deltas and new columns

- Sources differ too. Say you have an archive with years of snapshots.
- Put them in one DataFrame, and load them in one call. loadx goes through them by date, and builds the full history.
- Do this before the daily runs, because older dates can't be added later.
- Maybe your source sends only the changed rows. Set the source type to incremental, and the missing keys stay open.
- And when the source gets a new column, the load stops by default. Set add new columns, and loadx adds it to the table. Existing versions get a null.

## The other loaders

- Now the other loaders. They have the same shape: a DataFrame, a table, and a few options.
- SCD1 updates in place. Changed rows are updated, new keys are inserted, and nothing is deleted.
- Overwrite replaces a whole table, or one slice of it. Here, only the second of June is replaced, so you can run it again safely.
- Append adds rows, for events that never change. It has no key, so running it twice adds them twice.
- And the CDC loader takes complete rows with an operation and a sequence, from Debezium for example. Load SCD1 keeps the latest values. Load SCD2 keeps the history.

## In a real project

- So how does this look in a project? Here is a customer table with a tier, built from raw customers and orders.
- The logic is in three SQL files. Each one is a plain select, and reads the file before it by name.
- The first keeps the paid orders. The second adds them up. The third joins the customers, and sets the tier.
- One notebook declares the table. The decorator holds the name, the key, the write strategy and the options.
- The function only returns rows. Here, it runs the three SQL files, with the run date as a parameter.
- Then the last cell calls load. The rest of the notebook is the install and the run date.
- A Databricks bundle sets up the daily job, which passes in the date. That makes five files, on top of the raw tables you already have.

## Three daily runs

- Let's run it for three days.
- On day one, three customers go in. Tom has spent more than a thousand, so Tom is gold.
- On day two, Priya moves, Mei reaches gold, and Lena is new. Two versions closed, three added.
- On day three, Priya reaches gold, and Tom is missing from the export, so Tom's version is closed.
- Every change of city or tier has its own version, and nobody wrote a merge.

## Hand it over as SQL

- Some teams want to run everything in a SQL warehouse, without Python.
- Call generate SQL on the same table. You get one script, with your SQL files, the checks and the merge.
- Anyone can read it, review it, and run it. For this table, it writes the same rows. The date is fixed in the script, so generate one for each run.

## When a run goes wrong

- Now the part that matters in production. What happens when a run goes wrong?
- Run the same snapshot again, and nothing changes. So a retry is safe.
- Send an older snapshot, and the load stops, because it would break the order of the history.
- Send two different rows for one key and date, and it stops as well.
- And if an export breaks off halfway, max delete fraction stops the load, instead of closing most of your customers. It is off by default, so set a limit for your own tables.
- In all three, the error comes before anything is written.

## Which loader for which table

- Here is the short version, to keep.
- Dimensions with history: SCD2. Only the latest values: SCD1.
- Facts by day, or small lookup tables: overwrite. Events: append.
- And a change feed from a database: CDC, with or without history.
- In the decorator, that choice is the write strategy. So every table in your project reads the same way.

## Start with one table

- To start, install loadx, and pick one table you load today with a merge of your own.
- Build it next to the old one, preview it, and compare the two.
- The docs have a page for every loader, and a quick start that takes a few minutes.

