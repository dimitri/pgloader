JAR          ?= /pgloader.jar
PGLOADER_CMD ?= java -jar $(JAR)
REGRESS_FLAGS ?=

.PHONY: all mytest sakila f1db source mytest-v3 my-cnf data-only

all: mytest sakila f1db my-cnf data-only

mytest:
	$(PGLOADER_CMD) mytest/mytest.load
	java -jar $(JAR) regress $(REGRESS_FLAGS) mytest

data-only:
	$(PGLOADER_CMD) data-only/data-only.load
	java -jar $(JAR) regress $(REGRESS_FLAGS) data-only

sakila:
	$(PGLOADER_CMD) sakila/sakila.load
	java -jar $(JAR) regress $(REGRESS_FLAGS) sakila

f1db:
	$(PGLOADER_CMD) f1db/f1db.load
	java -jar $(JAR) regress $(REGRESS_FLAGS) f1db

# my-cnf: verify that credentials are read from ~/.my.cnf (issue #767).
# The load file uses a URI with no user/password; both v3 and v4 must fill
# them in from the [pgloader] section placed in the container by the Dockerfile.
my-cnf:
	$(PGLOADER_CMD) my-cnf/my-cnf.load
	java -jar $(JAR) regress $(REGRESS_FLAGS) my-cnf

# mytest-v3: same suite against the v3 binary, compared against
# .v3 variant expected files that capture deliberate v3 vs v4 differences
# (bit vs bit varying, trigger naming, sequence reset of empty tables).
# 19-decoding-as is v4 only: the v3 binary built from src/ does not apply
# DECODING TABLE NAMES MATCHING … AS utf8 to latin1 columns.
mytest-v3:
	pgloader --client-min-messages notice mytest/mytest.load
	java -jar $(JAR) regress $(REGRESS_FLAGS) --variant v3 --exclude 19-decoding-as mytest

all-v3: mytest-v3 sakila-v3 f1db-v3
	@:

%-v3:
	$(MAKE) $* PGLOADER_CMD="pgloader --client-min-messages notice"

%-v3-debug:
	$(MAKE) $* PGLOADER_CMD="pgloader --debug --client-min-messages debug"

update-expected-%:
	java -jar $(JAR) regress --update $*

update-expected-v3-%:
	java -jar $(JAR) regress --update --variant v3 $*
