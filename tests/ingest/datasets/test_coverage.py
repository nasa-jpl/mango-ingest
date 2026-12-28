import importlib
import inspect
import pkgutil
import unittest
from collections import defaultdict

import tests.ingest.datasets
from masschange.dataproducts.utils import get_dataproduct_classes
# import the module rather than the abstract test-case class, which would otherwise be collected here too
from tests.ingest.datasets import base


def _get_test_cases_by_product_id():
    """Map the id of each product to the names of the dataset test cases which test it"""
    test_cases = set()
    for module_info in pkgutil.walk_packages(tests.ingest.datasets.__path__, f'{tests.ingest.datasets.__name__}.'):
        module = importlib.import_module(module_info.name)
        test_cases.update(cls for _, cls in inspect.getmembers(module, inspect.isclass)
                          if issubclass(cls, base.DatasetReaderTestCaseBase) and cls is not base.DatasetReaderTestCaseBase)

    names_by_product_id = defaultdict(list)
    for cls in test_cases:
        # compare ids rather than classes, since a test case may use a stub subclass of the product (e.g. OFFRED)
        names_by_product_id[cls.dataset_cls.get_full_id()].append(f'{cls.__module__}.{cls.__qualname__}')
    return names_by_product_id


class DatasetTestCoverageTestCase(unittest.TestCase):
    """
    Every product must have exactly one dataset test case.  A test copied from another product's without updating its
    dataset_cls still passes, but leaves its intended product untested.
    """

    def test_every_product_has_a_dataset_test(self):
        product_ids = {cls.get_full_id() for cls in get_dataproduct_classes()}
        self.assertEqual([], sorted(product_ids - _get_test_cases_by_product_id().keys()),
                         'products without a dataset test case')

    def test_no_product_is_tested_by_several_test_cases(self):
        duplicates = {product_id: sorted(names) for product_id, names in _get_test_cases_by_product_id().items()
                      if len(names) > 1}
        self.assertEqual({}, duplicates, 'products with several dataset test cases: is one a copy with the wrong dataset_cls?')


if __name__ == '__main__':
    unittest.main()
