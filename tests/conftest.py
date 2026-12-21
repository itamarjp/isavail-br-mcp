import os
import tempfile

# o servidor abre o SQLite ao ser importado; nos testes isso vai para um diretório temporário
os.environ.setdefault("ISAVAIL_DB", os.path.join(tempfile.mkdtemp(), "isavail-cache.sqlite"))
