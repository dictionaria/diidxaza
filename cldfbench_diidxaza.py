import pathlib
import sqlite3
import itertools
import contextlib
import collections

from pydictionaria.dataset import Dataset as BaseDataset
from pydictionaria.sfm2cldf import Tables


def multisplit(s, seps):
    res = [s]
    for sep in seps:
        res = list(itertools.chain(*(ss.split(sep) for ss in res)))
    return [i.strip() for i in res if i and i.strip()]


def split_arrays(row, array_cols):
    return {k: multisplit(v, array_cols[k]) if k in array_cols else v for k, v in row.items()}


def iter_select(cu, sql):
    cu.execute(sql)
    keys = [x[0] for x in cu.description]

    for row in cu.fetchall():
        d = collections.OrderedDict()
        for k, v in zip(keys, row):
            if v and v.strip():
                d[k] = v
        yield d


def reorder_extra_columns(table, order: list[str]):
    old = [c.name for c in table.tableSchema.columns]
    table.tableSchema.columns = sorted(
        table.tableSchema.columns,
        key=lambda c: order.index(c.name) + 10 if c.name in order else old.index(c.name))


class Dataset(BaseDataset):
    dir = pathlib.Path(__file__).parent
    id = "diidxaza"

    def cmd_makecldf(self, args):
        with contextlib.closing(sqlite3.connect(self.raw_dir / 'plantsdb-dictionaria-20190904.sqlite')) as conn:
            cu = conn.cursor()
            entries = list(iter_select(cu, 'SELECT * FROM entries'))
            senses = list(iter_select(cu, 'SELECT * FROM senses'))
            examples = list(iter_select(cu, 'SELECT * FROM examples WHERE zapaptext IS NOT NULL'))

        # processing
        img2taxa = collections.defaultdict(set)  # Map img ID to associated taxa.
        for sense in senses:
            if 'AssociatedTaxa' in sense:
                taxa = sense['AssociatedTaxa'].split(';')
                images = sense.get('SpecimenImagesByTaxa', '').split(';')
                assert len(taxa) == len(images)

                for taxon, imgs in zip(taxa, images):
                    for img in imgs.split(','):
                        img = img.strip()
                        if img:
                            img2taxa[img].add(taxon)

        audio2desc = {}
        for ex in examples:
            if 'Audio' in ex:
                audio2desc[ex['Audio']] = ex.get('ZapAPText', '')

        entries = [
            {self.md.properties.entry_map.get(k, k): v for k, v in row.items()}
            for row in entries]
        entries = [split_arrays(row, {'Sources': ';'}) for row in entries]
        for entry in entries:
            entry['Language_ID'] = self.md.language.id

        senses = [
            {self.md.properties.sense_map.get(k, k): v for k, v in row.items()} for row in senses]
        senses = [split_arrays(row, {'Media_IDs': ',;'}) for row in senses]

        examples = [
            {self.md.properties.example_map.get(k, k): v for k, v in row.items()}
            for row in examples]
        examples = [
            split_arrays(row, {'Media_IDs': ';', 'Sources': ';', 'Sense_IDs': ';'})
            for row in examples]
        for example in examples:
            example['Language_ID'] = self.md.language.id

        media = list(self.media_catalog.iter_media_rows(self.md.language.id))
        self.media_catalog.add_derived_media_references(senses)
        assert all(k in {r['ID'] for r in media} for k in img2taxa)
        for m in media:
            if m['ID'] in img2taxa:
                m['Description'] = f"Taxa: {', '.join(img2taxa[m['ID']])}"
            if m['ID'] in audio2desc:
                m['Description'] = audio2desc[m['ID']]

        tables = Tables(entries=entries, senses=senses, examples=examples, media=media)

        # cldf schema
        self.make_schema(args.writer.cldf, tables)
        args.writer.cldf['EntryTable', 'Sources'].separator = ";"
        args.writer.cldf['ExampleTable', 'Sources'].separator = ";"
        args.writer.cldf['SenseTable', 'Media_IDs'].titles = 'SpecimenImagesByTaxa'
        args.writer.cldf['ExampleTable', 'Media_IDs'].titles = 'Audio'

        reorder_extra_columns(
            args.writer.cldf['ExampleTable'],
            ['alt_translation1', 'alt_translation2', 'Sense_IDs', 'Media_IDs', 'Sources'])
        reorder_extra_columns(
            args.writer.cldf['SenseTable'],
            ['alt_translation1', 'alt_translation2', 'Media_IDs', 'AssociatedTaxa'])

        # output
        self.add_properties(args.writer.cldf)
        args.writer.objects['LanguageTable'] = [self.md.language_row()]
        tables.write(args.writer)
