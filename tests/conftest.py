import pytest

from dpf import enums


@pytest.fixture(autouse=True)
def restore_enums():
    """Undoes enum overrides made by a test, since they apply to the whole process (ENUM-04)."""
    classes = (enums.MetadataColumns, enums.Defaults, *enums.VALUE_CLASSES)
    saved = {cls: cls.members() for cls in classes}
    yield
    for cls, members in saved.items():
        for name in cls.members():
            if name not in members:
                delattr(cls, name)
        for name, value in members.items():
            setattr(cls, name, value)
