import mobility


class _OutputTemplates:
    """Keep result tests concise while binding declarations to each model."""

    def __getattr__(self, name):
        def declare(*args, **kwargs):
            return lambda model: getattr(mobility.outputs, name)(model, *args, **kwargs)
        return declare


output_templates = _OutputTemplates()


def batch_for_model(model, declarations):
    """Bind named test requests to a model and return a normal batch."""
    return mobility.batch(**{name: declaration(model) for name, declaration in declarations.items()})
