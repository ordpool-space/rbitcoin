Changed

- **A page the spend-index reader serves decodes no transaction past `--max-sh-creates` outputs.** A newest-first or oldest-first Esplora history page of a script above the cap refuses a row, a spender's parent or a cursor whose transaction has more outputs than the cap before decoding it (Esplora 503), and refuses a page whose transactions pay the script more than the cap times beyond once each. Without the spend index, a cursor so refused answers the create cap, as the page does.
