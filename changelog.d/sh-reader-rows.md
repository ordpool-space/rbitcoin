Changed

- **A history page of a script above `--max-sh-creates` reads the inputs
  of its own spenders only.** The page orders and filters the rows of its
  heights first and values only the rows it returns, so a height with many
  spending transactions no longer exceeds the reader's page budget; a
  page's input reads are bounded by its row count.
