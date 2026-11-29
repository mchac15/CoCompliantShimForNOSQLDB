name = main

all: $(name).pdf

$(name).pdf: $(name).tex titlepage.tex chapters/*.tex references.bib
	pdflatex -interaction=nonstopmode $(name)
	bibtex $(name)
	pdflatex -interaction=nonstopmode $(name)
	pdflatex -interaction=nonstopmode $(name)

clean:
	rm -f *.aux *.bbl *.blg *.log *.out *.toc *.fls *.fdb_latexmk *.synctex.gz $(name).pdf

.PHONY: all clean
