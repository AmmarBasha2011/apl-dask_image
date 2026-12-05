"""مولّد تلقائياً — مكتبة dask_image لـ APL.

مكتبة dask_image للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية dask_image، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

DASK_IMAGE_FUNCS = {
    "داسك_يماج_ندفاورير_فاورير_جاوسيان": "dask_image.ndfourier.fourier_gaussian",
    "داسك_يماج_ندفاورير_فاورير_شيفت": "dask_image.ndfourier.fourier_shift",
    "داسك_يماج_ندفاورير_فاورير_ونيفورم": "dask_image.ndfourier.fourier_uniform",
    "داسك_يماج_ندفيلتيرس_التفاف": "dask_image.ndfilters.convolve",
    "داسك_يماج_ندفيلتيرس_بريويت": "dask_image.ndfilters.prewitt",
    "داسك_يماج_ندفيلتيرس_بيرسينتيل_صفّي": "dask_image.ndfilters.percentile_filter",
    "داسك_يماج_ندفيلتيرس_ثريشولد_لوكال": "dask_image.ndfilters.threshold_local",
    "داسك_يماج_ندفيلتيرس_جاوسيان": "dask_image.ndfilters.gaussian",
    "داسك_يماج_ندفيلتيرس_جاوسيان_جرادينت_ماجنيتود": "dask_image.ndfilters.gaussian_gradient_magnitude",
    "داسك_يماج_ندفيلتيرس_جاوسيان_صفّي": "dask_image.ndfilters.gaussian_filter",
    "داسك_يماج_ندفيلتيرس_جاوسيان_لابلاك": "dask_image.ndfilters.gaussian_laplace",
    "داسك_يماج_ندفيلتيرس_جينيريك_صفّي": "dask_image.ndfilters.generic_filter",
    "داسك_يماج_ندفيلتيرس_رانك_صفّي": "dask_image.ndfilters.rank_filter",
    "داسك_يماج_ندفيلتيرس_سوبيل": "dask_image.ndfilters.sobel",
    "داسك_يماج_ندفيلتيرس_كوريلات": "dask_image.ndfilters.correlate",
    "داسك_يماج_ندفيلتيرس_لابلاك": "dask_image.ndfilters.laplace",
    "داسك_يماج_ندفيلتيرس_ماكسيموم_صفّي": "dask_image.ndfilters.maximum_filter",
    "داسك_يماج_ندفيلتيرس_مينيموم_صفّي": "dask_image.ndfilters.minimum_filter",
    "داسك_يماج_ندفيلتيرس_وسيط_صفّي": "dask_image.ndfilters.median_filter",
    "داسك_يماج_ندفيلتيرس_ونيفورم_صفّي": "dask_image.ndfilters.uniform_filter",
    "داسك_يماج_ندمورف_بيناري_ديلاتيون": "dask_image.ndmorph.binary_dilation",
    "داسك_يماج_ندمورف_بيناري_كلوسينج": "dask_image.ndmorph.binary_closing",
    "داسك_يماج_ندمورف_بيناري_وبينينج": "dask_image.ndmorph.binary_opening",
    "داسك_يماج_ندمورف_بيناري_يروسيون": "dask_image.ndmorph.binary_erosion",
    "داسك_يماج_ندميسور_اري": "dask_image.ndmeasure.area",
    "داسك_يماج_ندميسور_جد_وبجيكتس": "dask_image.ndmeasure.find_objects",
    "داسك_يماج_ندميسور_ستاندارد_ديفياتيون": "dask_image.ndmeasure.standard_deviation",
    "داسك_يماج_ندميسور_سينتير_من_ماس": "dask_image.ndmeasure.center_of_mass",
    "داسك_يماج_ندميسور_فاريانك": "dask_image.ndmeasure.variance",
    "داسك_يماج_ندميسور_لابيل": "dask_image.ndmeasure.label",
    "داسك_يماج_ندميسور_لابيليد_كومبريهينسيون": "dask_image.ndmeasure.labeled_comprehension",
    "داسك_يماج_ندميسور_ماكسيموم": "dask_image.ndmeasure.maximum",
    "داسك_يماج_ندميسور_ماكسيموم_بوسيتيون": "dask_image.ndmeasure.maximum_position",
    "داسك_يماج_ندميسور_متوسط": "dask_image.ndmeasure.mean",
    "داسك_يماج_ندميسور_مجموع": "dask_image.ndmeasure.sum",
    "داسك_يماج_ندميسور_مجموع_لابيلس": "dask_image.ndmeasure.sum_labels",
    "داسك_يماج_ندميسور_مينيموم": "dask_image.ndmeasure.minimum",
    "داسك_يماج_ندميسور_مينيموم_بوسيتيون": "dask_image.ndmeasure.minimum_position",
    "داسك_يماج_ندميسور_هيستوجرام": "dask_image.ndmeasure.histogram",
    "داسك_يماج_ندميسور_وسيط": "dask_image.ndmeasure.median",
    "داسك_يماج_ندميسور_يكستريما": "dask_image.ndmeasure.extrema",
}

DASK_IMAGE_CONSTS = {
}

IMPORT_MODULES = ['dask_image', 'dask_image.ndfilters', 'dask_image.ndfourier', 'dask_image.ndmeasure', 'dask_image.ndmorph']
IMPORT_CHECK = r"(?<![\w.])(?:dask_image)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

DASK_IMAGE_HELP = [
    "# dask_image - مكتبة dask_image للغة APL",
]

_DASK_IMAGE_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _dask_image_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in DASK_IMAGE_CONSTS:
        return DASK_IMAGE_CONSTS[word]
    if word in DASK_IMAGE_FUNCS:
        return DASK_IMAGE_FUNCS[word] + (open_paren or "")
    return match.group(0)


def DASK_IMAGE_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _DASK_IMAGE_TOKEN.sub(_dask_image_replace, text)
