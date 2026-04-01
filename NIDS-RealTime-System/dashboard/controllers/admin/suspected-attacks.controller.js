// [GET] /admin/suspected-attacks
module.exports.index = async (req, res) => {
    res.render('admin/pages/suspected-attacks', {
        title: 'Nghi ngờ tấn công',
        currentRoute: 'suspected-attacks'
    });
};
