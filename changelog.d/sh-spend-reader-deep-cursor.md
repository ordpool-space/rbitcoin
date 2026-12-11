Changed

- **A deep history page above `--max-sh-creates` reads about what the
  first page reads.** A page from `--sh-spend-index` reads the script's
  create list and spend lists by fk range from the cursor's block, a few
  store pages at a time, in both orders, instead of loading the lists
  whole for every page. The reader page's INFO line names in `creates=`
  the script's creates and in `spenders=` its list entries plus the
  spending transactions of the blocks read for the gap.
